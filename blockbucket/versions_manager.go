package blockbucket

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"slices"
	"time"

	"github.com/Liphium/pgo"
	bolt "go.etcd.io/bbolt"
)

var (
	PermVersionsRead  = pgo.Perm()
	PermVersionsWrite = pgo.Perm()
	PermVersionsClose = pgo.Perm()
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
	b := make([]byte, 8) // cause 64 bit = 8 * 8 bit = 8 byte
	binary.BigEndian.PutUint64(b, seq)
	return b
}

func objVersionPrefix(objectId ObjectId) []byte {
	return append([]byte(objectId), 0) // this 0 is for safety to make sure that the prefix is unique and doesn't collide with anything
}

func objVersionKey(objectId ObjectId, seqBytes []byte) []byte {
	return append(objVersionPrefix(objectId), seqBytes...)
}

func getObject(objectsBucket *bolt.Bucket, objectId ObjectId) (Object, error) {
	raw := objectsBucket.Get([]byte(objectId))
	if raw == nil {
		return Object{}, ErrNotFound
	}
	var obj Object
	if _, err := obj.UnmarshalMsg(raw); err != nil {
		return Object{}, fmt.Errorf("unmarshal object %q: %w", objectId, err)
	}
	return obj, nil
}

func putObject(objectsBucket *bolt.Bucket, obj Object) error {
	data, err := obj.MarshalMsg(nil)
	if err != nil {
		return fmt.Errorf("marshal object %q: %w", obj.ObjectId, err)
	}
	if err := objectsBucket.Put([]byte(obj.ObjectId), data); err != nil {
		return fmt.Errorf("put object %q: %w", obj.ObjectId, err)
	}
	return nil
}

func putVersion(versionsBucket, objVersionsBucket *bolt.Bucket, v Version) error {
	key := seqKey(v.Seq)
	data, err := v.MarshalMsg(nil)
	if err != nil {
		return fmt.Errorf("marshal version: %w", err)
	}
	if err := versionsBucket.Put(key, data); err != nil {
		return fmt.Errorf("put version: %w", err)
	}
	if err := objVersionsBucket.Put(objVersionKey(v.ObjectId, key), nil); err != nil {
		return fmt.Errorf("put object index entry: %w", err)
	}
	return nil
}

func deleteObjectVersions(versionsBucket, objVersionsBucket *bolt.Bucket, objectId ObjectId) error {
	prefix := objVersionPrefix(objectId)
	c := objVersionsBucket.Cursor()

	var idxKeys [][]byte
	for k, _ := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, _ = c.Next() {
		idxKeys = append(idxKeys, bytes.Clone(k))
	}

	for _, idxKey := range idxKeys {
		if err := versionsBucket.Delete(idxKey[len(prefix):]); err != nil {
			return fmt.Errorf("delete old version: %w", err)
		}
		if err := objVersionsBucket.Delete(idxKey); err != nil {
			return fmt.Errorf("delete object index entry: %w", err)
		}
	}
	return nil
}

// applyVersion writes a single version (with v.Seq already set) and updates the object table.
func applyVersion(tx *bolt.Tx, v Version) error {
	versionsBucket := tx.Bucket(bucketVersions)
	objectsBucket := tx.Bucket(bucketObjects)
	objVersionsBucket := tx.Bucket(bucketObjVersions)

	switch v.Operation {
	case OperationCreate:
		if err := deleteObjectVersions(versionsBucket, objVersionsBucket, v.ObjectId); err != nil {
			return err
		}
		if err := putVersion(versionsBucket, objVersionsBucket, v); err != nil {
			return err
		}
		return putObject(objectsBucket, Object{
			ObjectId:  v.ObjectId,
			LatestSeq: v.Seq,
			Hash:      v.Hash,
			Size:      v.Size,
			CreatedAt: v.CreatedAt,
			UpdatedAt: v.CreatedAt,
		})

	case OperationUpdate:
		obj, err := getObject(objectsBucket, v.ObjectId)
		if err != nil {
			return err
		}
		if err := putVersion(versionsBucket, objVersionsBucket, v); err != nil {
			return err
		}
		obj.LatestSeq = v.Seq
		obj.Hash = v.Hash
		obj.Size = v.Size
		obj.UpdatedAt = v.CreatedAt
		return putObject(objectsBucket, obj)

	case OperationDelete:
		if err := objectsBucket.Delete([]byte(v.ObjectId)); err != nil {
			return fmt.Errorf("delete object %q: %w", v.ObjectId, err)
		}
		return putVersion(versionsBucket, objVersionsBucket, v)

	default:
		return fmt.Errorf("unknown operation %d for version %d", v.Operation, v.Seq)
	}
}

// Create records a create (or overwrite if the object already exists) operation,
// deletes any previous versions for the object, and upserts the object metadata.
func (vm *VersionManager) Create(objectId ObjectId, hash string, size int64) (Version, error) {
	pgo.AllowLib("go.etcd.io/bbolt", "time")
	pgo.Uses(PermVersionsWrite)
	version := Version{
		ObjectId:  objectId,
		Operation: OperationCreate,
		Hash:      hash,
		Size:      size,
		CreatedAt: time.Now().UTC(),
	}

	err := vm.db.Update(func(tx *bolt.Tx) error {
		seq, err := tx.Bucket(bucketVersions).NextSequence()
		if err != nil {
			return fmt.Errorf("next sequence: %w", err)
		}
		version.Seq = seq
		return applyVersion(tx, version)
	})
	return version, err
}

type CreateBatchItem struct {
	ObjectId ObjectId
	Hash     string
	Size     int64
}

// CreateBatch records multiple create operations in a single database transaction.
func (vm *VersionManager) CreateBatch(items []CreateBatchItem) ([]Version, error) {
	pgo.AllowLib("go.etcd.io/bbolt", "time")
	pgo.Uses(PermVersionsWrite)
	versions := make([]Version, 0, len(items))
	now := time.Now().UTC()

	err := vm.db.Update(func(tx *bolt.Tx) error {
		versionsBucket := tx.Bucket(bucketVersions)
		for _, item := range items {
			seq, err := versionsBucket.NextSequence()
			if err != nil {
				return fmt.Errorf("next sequence: %w", err)
			}
			v := Version{
				Seq:       seq,
				ObjectId:  item.ObjectId,
				Operation: OperationCreate,
				Hash:      item.Hash,
				Size:      item.Size,
				CreatedAt: now,
			}
			if err := applyVersion(tx, v); err != nil {
				return err
			}
			versions = append(versions, v)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return versions, nil
}

// Update records an update operation and updates the object metadata.
func (vm *VersionManager) Update(objectId ObjectId, patchId string, hash string, size int64) (Version, error) {
	pgo.AllowLib("go.etcd.io/bbolt", "time")
	pgo.Uses(PermVersionsWrite)
	version := Version{
		ObjectId:  objectId,
		Operation: OperationUpdate,
		PatchId:   patchId,
		Hash:      hash,
		Size:      size,
		CreatedAt: time.Now().UTC(),
	}

	err := vm.db.Update(func(tx *bolt.Tx) error {
		seq, err := tx.Bucket(bucketVersions).NextSequence()
		if err != nil {
			return fmt.Errorf("next sequence: %w", err)
		}
		version.Seq = seq
		return applyVersion(tx, version)
	})
	return version, err
}

// Delete records a delete operation and removes the object metadata.
func (vm *VersionManager) Delete(objectId ObjectId) (Version, error) {
	pgo.AllowLib("go.etcd.io/bbolt", "time")
	pgo.Uses(PermVersionsWrite)
	version := Version{
		ObjectId:  objectId,
		Operation: OperationDelete,
		CreatedAt: time.Now().UTC(),
	}

	err := vm.db.Update(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketObjects).Get([]byte(objectId)) == nil {
			return ErrNotFound
		}
		seq, err := tx.Bucket(bucketVersions).NextSequence()
		if err != nil {
			return fmt.Errorf("next sequence: %w", err)
		}
		version.Seq = seq
		return applyVersion(tx, version)
	})
	return version, err
}

// Since returns all operations with a sequence number strictly greater than seq, ordered ascending.
// When an object has a Create or Overwrite in the range, any subsequent Updates for that object
// are collapsed into a single OperationCreate with the latest Seq, Hash, Size, and CreatedAt in O(n).
func (vm *VersionManager) Since(seq uint64) ([]Version, error) {
	pgo.AllowLib("go.etcd.io/bbolt")
	pgo.Uses(PermVersionsRead)
	var result []Version
	createIdx := make(map[ObjectId]int)

	err := vm.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket(bucketVersions).Cursor()

		for k, raw := c.Seek(seqKey(seq + 1)); k != nil; k, raw = c.Next() {
			var v Version
			if _, err := v.UnmarshalMsg(raw); err != nil {
				return fmt.Errorf("unmarshal version: %w", err)
			}

			switch v.Operation {
			case OperationCreate:
				if idx, ok := createIdx[v.ObjectId]; ok {
					result[idx].Seq = 0
				}
				createIdx[v.ObjectId] = len(result)
				result = append(result, v)
			case OperationUpdate:
				if idx, ok := createIdx[v.ObjectId]; ok {
					result[idx].Seq = 0
					v.Operation = OperationCreate
					createIdx[v.ObjectId] = len(result)
				}
				result = append(result, v)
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

	// Compact tombstoned entries while preserving ascending Seq order in O(n).
	n := 0
	for _, v := range result {
		if v.Seq != 0 {
			result[n] = v
			n++
		}
	}
	return result[:n], nil
}

// GetObject returns the current metadata for a single object, or ErrNotFound if it does not exist.
func (vm *VersionManager) GetObject(objectId ObjectId) (Object, error) {
	pgo.AllowLib("go.etcd.io/bbolt")
	pgo.Uses(PermVersionsRead)
	var obj Object
	err := vm.db.View(func(tx *bolt.Tx) error {
		var err error
		obj, err = getObject(tx.Bucket(bucketObjects), objectId)
		return err
	})
	return obj, err
}

// GetObjects returns all current objects.
func (vm *VersionManager) GetObjects() ([]Object, error) {
	pgo.AllowLib("go.etcd.io/bbolt")
	pgo.Uses(PermVersionsRead)
	var objects []Object
	err := vm.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketObjects).ForEach(func(_, raw []byte) error {
			var obj Object
			if _, err := obj.UnmarshalMsg(raw); err != nil {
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
func (vm *VersionManager) LatestSeq() (uint64, error) {
	pgo.AllowLib("go.etcd.io/bbolt")
	pgo.Uses(PermVersionsRead)
	var seq uint64
	err := vm.db.View(func(tx *bolt.Tx) error {
		seq = tx.Bucket(bucketVersions).Sequence()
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
func (vm *VersionManager) LatestVersions() ([]Version, uint64, error) {
	pgo.AllowLib("go.etcd.io/bbolt")
	pgo.Uses(PermVersionsRead)
	var versions []Version
	var seq uint64

	err := vm.db.View(func(tx *bolt.Tx) error {
		seq = tx.Bucket(bucketVersions).Sequence()
		return tx.Bucket(bucketObjects).ForEach(func(_, raw []byte) error {
			var obj Object
			if _, err := obj.UnmarshalMsg(raw); err != nil {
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

// Import applies one or more server versions (expected in ascending Seq order) to the local
// history in a single transaction. For any Create or Overwrite, previous local versions for
// that object are deleted before inserting the new version.
func (vm *VersionManager) Import(versions ...Version) error {
	pgo.AllowLib("go.etcd.io/bbolt")
	pgo.Uses(PermVersionsWrite)
	if len(versions) == 0 {
		return nil
	}

	return vm.db.Update(func(tx *bolt.Tx) error {
		versionsBucket := tx.Bucket(bucketVersions)

		for _, v := range versions {
			if v.Seq > versionsBucket.Sequence() {
				if err := versionsBucket.SetSequence(v.Seq); err != nil {
					return fmt.Errorf("set sequence %d: %w", v.Seq, err)
				}
			}
			if err := applyVersion(tx, v); err != nil {
				return err
			}
		}
		return nil
	})
}

// Close closes the underlying bbolt database.
func (vm *VersionManager) Close() error {
	pgo.AllowLib("go.etcd.io/bbolt")
	pgo.Uses(PermVersionsClose)
	return vm.db.Close()
}
