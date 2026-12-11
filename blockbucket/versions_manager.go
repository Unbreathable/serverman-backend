package versions

import (
	"cmp"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	bolt "go.etcd.io/bbolt"
)

type VersionManager struct {
	db *bolt.DB
}

func NewVersionManager(filePath string) (*VersionManager, error) {
	db, err := Open(filePath)
	if err != nil {
		return nil, err
	}
	return &VersionManager{db: db}, nil
}

func seqKey(seq uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, seq)
	return b
}

func putVersion(versionsBucket, objVersionsBucket *bolt.Bucket, v Version) error {
	key := seqKey(uint64(v.Seq))
	data, err := v.MarshalMsg(nil)
	if err != nil {
		return fmt.Errorf("marshal version: %w", err)
	}
	if err := versionsBucket.Put(key, data); err != nil {
		return fmt.Errorf("put version: %w", err)
	}

	sub, err := objVersionsBucket.CreateBucketIfNotExists([]byte(v.ObjectId))
	if err != nil {
		return fmt.Errorf("create object index bucket: %w", err)
	}
	if err := sub.Put(key, nil); err != nil {
		return fmt.Errorf("put object index entry: %w", err)
	}
	return nil
}

func deleteObjectVersions(versionsBucket, objVersionsBucket *bolt.Bucket, objectId string) error {
	objKey := []byte(objectId)
	sub := objVersionsBucket.Bucket(objKey)
	if sub == nil {
		return nil
	}
	if err := sub.ForEach(func(k, _ []byte) error {
		return versionsBucket.Delete(k)
	}); err != nil {
		return fmt.Errorf("delete old versions: %w", err)
	}
	if err := objVersionsBucket.DeleteBucket(objKey); err != nil {
		return fmt.Errorf("delete object index bucket: %w", err)
	}
	return nil
}

func putObject(objectsBucket *bolt.Bucket, obj Object) error {
	data, err := json.Marshal(obj)
	if err != nil {
		return fmt.Errorf("marshal object: %w", err)
	}
	if err := objectsBucket.Put([]byte(obj.ObjectId), data); err != nil {
		return fmt.Errorf("put object: %w", err)
	}
	return nil
}

// Create records a create (or overwrite if the object already exists) operation,
// deletes any previous versions for the object, and upserts the object metadata.
func (vm *VersionManager) Create(objectId string, hash string, size int64) (Version, error) {
	now := time.Now().UTC()
	version := Version{
		ObjectId:  objectId,
		Operation: OperationCreate,
		Hash:      hash,
		Size:      size,
		CreatedAt: now,
	}

	err := vm.db.Update(func(tx *bolt.Tx) error {
		versionsBucket := tx.Bucket(bucketVersions)
		objectsBucket := tx.Bucket(bucketObjects)
		objVersionsBucket := tx.Bucket(bucketObjVersions)

		if objectsBucket.Get([]byte(objectId)) != nil {
			version.Operation = OperationOverwrite
		}

		if err := deleteObjectVersions(versionsBucket, objVersionsBucket, objectId); err != nil {
			return err
		}

		seq, err := versionsBucket.NextSequence()
		if err != nil {
			return fmt.Errorf("next sequence: %w", err)
		}
		version.Seq = int64(seq)

		if err := putVersion(versionsBucket, objVersionsBucket, version); err != nil {
			return err
		}

		obj := Object{
			ObjectId:  objectId,
			LatestSeq: version.Seq,
			Hash:      hash,
			Size:      size,
			CreatedAt: now,
			UpdatedAt: now,
		}
		return putObject(objectsBucket, obj)
	})
	return version, err
}

// Update records an update operation and updates the object metadata.
func (vm *VersionManager) Update(objectId string, hash string, size int64) (Version, error) {
	now := time.Now().UTC()
	version := Version{
		ObjectId:  objectId,
		Operation: OperationUpdate,
		Hash:      hash,
		Size:      size,
		CreatedAt: now,
	}

	err := vm.db.Update(func(tx *bolt.Tx) error {
		versionsBucket := tx.Bucket(bucketVersions)
		objectsBucket := tx.Bucket(bucketObjects)
		objVersionsBucket := tx.Bucket(bucketObjVersions)

		rawObj := objectsBucket.Get([]byte(objectId))
		if rawObj == nil {
			return ErrNotFound
		}

		var obj Object
		if err := json.Unmarshal(rawObj, &obj); err != nil {
			return fmt.Errorf("unmarshal object: %w", err)
		}

		seq, err := versionsBucket.NextSequence()
		if err != nil {
			return fmt.Errorf("next sequence: %w", err)
		}
		version.Seq = int64(seq)

		if err := putVersion(versionsBucket, objVersionsBucket, version); err != nil {
			return err
		}

		obj.LatestSeq = version.Seq
		obj.Hash = hash
		obj.Size = size
		obj.UpdatedAt = now
		return putObject(objectsBucket, obj)
	})
	return version, err
}

// Delete records a delete operation and removes the object metadata.
func (vm *VersionManager) Delete(objectId string) (Version, error) {
	now := time.Now().UTC()
	version := Version{
		ObjectId:  objectId,
		Operation: OperationDelete,
		CreatedAt: now,
	}

	err := vm.db.Update(func(tx *bolt.Tx) error {
		versionsBucket := tx.Bucket(bucketVersions)
		objectsBucket := tx.Bucket(bucketObjects)
		objVersionsBucket := tx.Bucket(bucketObjVersions)

		if objectsBucket.Get([]byte(objectId)) == nil {
			return ErrNotFound
		}

		if err := objectsBucket.Delete([]byte(objectId)); err != nil {
			return fmt.Errorf("delete object: %w", err)
		}

		seq, err := versionsBucket.NextSequence()
		if err != nil {
			return fmt.Errorf("next sequence: %w", err)
		}
		version.Seq = int64(seq)

		return putVersion(versionsBucket, objVersionsBucket, version)
	})
	return version, err
}

// Since returns all operations with a sequence number strictly greater than seq, ordered ascending.
// When an object has a Create or Overwrite in the range, any subsequent Updates for that object
// are collapsed into a single OperationCreate with the latest Seq, Hash, Size, and CreatedAt in O(n).
func (vm *VersionManager) Since(seq int64) ([]Version, error) {
	var result []Version
	createIdx := make(map[string]int)

	err := vm.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket(bucketVersions).Cursor()
		startKey := seqKey(uint64(seq + 1))

		for k, raw := c.Seek(startKey); k != nil; k, raw = c.Next() {
			var v Version
			if _, err := v.UnmarshalMsg(raw); err != nil {
				return fmt.Errorf("unmarshal version: %w", err)
			}

			switch v.Operation {
			case OperationCreate, OperationOverwrite:
				v.Operation = OperationCreate
				if idx, ok := createIdx[v.ObjectId]; ok {
					result[idx] = v
				} else {
					createIdx[v.ObjectId] = len(result)
					result = append(result, v)
				}
			case OperationUpdate:
				if idx, ok := createIdx[v.ObjectId]; ok {
					result[idx].Seq = v.Seq
					result[idx].Hash = v.Hash
					result[idx].Size = v.Size
					result[idx].CreatedAt = v.CreatedAt
				} else {
					result = append(result, v)
				}
			case OperationDelete:
				delete(createIdx, v.ObjectId)
				result = append(result, v)
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("query versions since %d: %w", seq, err)
	}
	return result, nil
}

// GetObjects returns all current objects.
func (vm *VersionManager) GetObjects() ([]Object, error) {
	var objects []Object
	err := vm.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketObjects).ForEach(func(_, raw []byte) error {
			var obj Object
			if err := json.Unmarshal(raw, &obj); err != nil {
				return fmt.Errorf("unmarshal object: %w", err)
			}
			objects = append(objects, obj)
			return nil
		})
	})
	if err != nil {
		return nil, fmt.Errorf("query objects: %w", err)
	}
	return objects, nil
}

// LatestSeq returns the latest sequence number issued by the versions bucket (0 if none).
func (vm *VersionManager) LatestSeq() (int64, error) {
	var seq int64
	err := vm.db.View(func(tx *bolt.Tx) error {
		seq = int64(tx.Bucket(bucketVersions).Sequence())
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("query latest seq: %w", err)
	}
	return seq, nil
}

// LatestVersions returns the latest version for each currently existing object
// as an OperationCreate entry (ordered by sequence number ascending), along with
// the latest sequence number in the database.
func (vm *VersionManager) LatestVersions() ([]Version, int64, error) {
	var versions []Version
	var seq int64

	err := vm.db.View(func(tx *bolt.Tx) error {
		seq = int64(tx.Bucket(bucketVersions).Sequence())
		return tx.Bucket(bucketObjects).ForEach(func(_, raw []byte) error {
			var obj Object
			if err := json.Unmarshal(raw, &obj); err != nil {
				return fmt.Errorf("unmarshal object: %w", err)
			}
			versions = append(versions, Version{
				Seq:       obj.LatestSeq,
				ObjectId:  obj.ObjectId,
				Operation: OperationCreate,
				Hash:      obj.Hash,
				Size:      obj.Size,
				CreatedAt: obj.UpdatedAt,
			})
			return nil
		})
	})
	if err != nil {
		return nil, 0, fmt.Errorf("query latest versions: %w", err)
	}

	slices.SortFunc(versions, func(a, b Version) int {
		return cmp.Compare(a.Seq, b.Seq)
	})
	return versions, seq, nil
}

// Import applies a batch of server versions (expected in ascending Seq order) to the local
// history in a single transaction. For any Create or Overwrite, previous local versions for
// that object are deleted before inserting the new version.
func (vm *VersionManager) Import(versions []Version) error {
	if len(versions) == 0 {
		return nil
	}

	return vm.db.Update(func(tx *bolt.Tx) error {
		versionsBucket := tx.Bucket(bucketVersions)
		objectsBucket := tx.Bucket(bucketObjects)
		objVersionsBucket := tx.Bucket(bucketObjVersions)

		for _, v := range versions {
			if uint64(v.Seq) > versionsBucket.Sequence() {
				if err := versionsBucket.SetSequence(uint64(v.Seq)); err != nil {
					return fmt.Errorf("set sequence %d: %w", v.Seq, err)
				}
			}

			switch v.Operation {
			case OperationCreate, OperationOverwrite:
				if err := deleteObjectVersions(versionsBucket, objVersionsBucket, v.ObjectId); err != nil {
					return err
				}
				if err := putVersion(versionsBucket, objVersionsBucket, v); err != nil {
					return err
				}
				obj := Object{
					ObjectId:  v.ObjectId,
					LatestSeq: v.Seq,
					Hash:      v.Hash,
					Size:      v.Size,
					CreatedAt: v.CreatedAt,
					UpdatedAt: v.CreatedAt,
				}
				if err := putObject(objectsBucket, obj); err != nil {
					return err
				}

			case OperationUpdate:
				rawObj := objectsBucket.Get([]byte(v.ObjectId))
				if rawObj == nil {
					return ErrNotFound
				}
				var obj Object
				if err := json.Unmarshal(rawObj, &obj); err != nil {
					return fmt.Errorf("unmarshal object: %w", err)
				}
				if err := putVersion(versionsBucket, objVersionsBucket, v); err != nil {
					return err
				}
				obj.LatestSeq = v.Seq
				obj.Hash = v.Hash
				obj.Size = v.Size
				obj.UpdatedAt = v.CreatedAt
				if err := putObject(objectsBucket, obj); err != nil {
					return err
				}

			case OperationDelete:
				if err := objectsBucket.Delete([]byte(v.ObjectId)); err != nil {
					return fmt.Errorf("delete object %q: %w", v.ObjectId, err)
				}
				if err := putVersion(versionsBucket, objVersionsBucket, v); err != nil {
					return err
				}

			default:
				return fmt.Errorf("unknown operation %d for version %d", v.Operation, v.Seq)
			}
		}
		return nil
	})
}

// Close closes the underlying bbolt database.
func (vm *VersionManager) Close() error {
	return vm.db.Close()
}
