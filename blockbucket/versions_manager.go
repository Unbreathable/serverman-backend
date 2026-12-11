package versions

import (
	"fmt"
	"time"

	"gorm.io/gorm"
)

type VersionManager struct {
	db *gorm.DB
}

func NewVersionManager(filePath string) (*VersionManager, error) {
	db, err := Open(filePath)
	if err != nil {
		return nil, err
	}
	return &VersionManager{db: db}, nil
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

	err := vm.db.Transaction(func(tx *gorm.DB) error {
		var count int64
		if err := tx.Model(&Object{}).Where("object_id = ?", objectId).Count(&count).Error; err != nil {
			return fmt.Errorf("check existing object: %w", err)
		}
		if count > 0 {
			version.Operation = OperationOverwrite
		}

		if err := tx.Where("object_id = ?", objectId).Delete(&Version{}).Error; err != nil {
			return fmt.Errorf("delete old versions: %w", err)
		}

		if err := tx.Create(&version).Error; err != nil {
			return fmt.Errorf("create version: %w", err)
		}

		obj := Object{
			ObjectId:  objectId,
			LatestSeq: version.Seq,
			Hash:      hash,
			Size:      size,
			CreatedAt: now,
			UpdatedAt: now,
		}
		if err := tx.Save(&obj).Error; err != nil {
			return fmt.Errorf("save object: %w", err)
		}

		return nil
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

	err := vm.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(&version).Error; err != nil {
			return fmt.Errorf("create version: %w", err)
		}

		res := tx.Model(&Object{}).
			Where("object_id = ?", objectId).
			Updates(map[string]any{
				"latest_seq": version.Seq,
				"hash":       hash,
				"size":       size,
				"updated_at": now,
			})
		if res.Error != nil {
			return fmt.Errorf("update object: %w", res.Error)
		}
		if res.RowsAffected == 0 {
			return gorm.ErrRecordNotFound
		}

		return nil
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

	err := vm.db.Transaction(func(tx *gorm.DB) error {
		res := tx.Where("object_id = ?", objectId).Delete(&Object{})
		if res.Error != nil {
			return fmt.Errorf("delete object: %w", res.Error)
		}
		if res.RowsAffected == 0 {
			return gorm.ErrRecordNotFound
		}

		if err := tx.Create(&version).Error; err != nil {
			return fmt.Errorf("create version: %w", err)
		}

		return nil
	})
	return version, err
}

// Since returns all operations with a sequence number strictly greater than seq, ordered ascending.
// When an object has a Create or Overwrite in the range, any subsequent Updates for that object
// are collapsed into a single OperationCreate with the latest Seq, Hash, Size, and CreatedAt in O(n).
func (vm *VersionManager) Since(seq int64) ([]Version, error) {
	var versions []Version
	if err := vm.db.Where("seq > ?", seq).Order("seq ASC").Find(&versions).Error; err != nil {
		return nil, fmt.Errorf("query versions since %d: %w", seq, err)
	}

	result := make([]Version, 0, len(versions))
	createIdx := make(map[string]int)

	for _, v := range versions {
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
	return result, nil
}

// GetObjects returns all current objects.
func (vm *VersionManager) GetObjects() ([]Object, error) {
	var objects []Object
	if err := vm.db.Find(&objects).Error; err != nil {
		return nil, fmt.Errorf("query objects: %w", err)
	}
	return objects, nil
}

// LatestSeq returns the latest sequence number issued by the versions table (0 if none).
func (vm *VersionManager) LatestSeq() (int64, error) {
	return latestSeq(vm.db)
}

func latestSeq(db *gorm.DB) (int64, error) {
	var seq int64
	if err := db.Raw("SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name = 'versions'), 0)").Scan(&seq).Error; err != nil {
		return 0, fmt.Errorf("query latest seq: %w", err)
	}
	return seq, nil
}

// LatestVersions returns the latest version for each currently existing object
// as an OperationCreate entry (ordered by sequence number ascending), along with
// the latest sequence number in the database.
func (vm *VersionManager) LatestVersions() ([]Version, int64, error) {
	var objects []Object
	var seq int64

	err := vm.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Order("latest_seq ASC").Find(&objects).Error; err != nil {
			return fmt.Errorf("query current objects: %w", err)
		}

		var err error
		seq, err = latestSeq(tx)
		return err
	})
	if err != nil {
		return nil, 0, err
	}

	versions := make([]Version, len(objects))
	for i, obj := range objects {
		versions[i] = Version{
			Seq:       obj.LatestSeq,
			ObjectId:  obj.ObjectId,
			Operation: OperationCreate,
			Hash:      obj.Hash,
			Size:      obj.Size,
			CreatedAt: obj.UpdatedAt,
		}
	}
	return versions, seq, nil
}

// Import applies a batch of server versions (expected in ascending Seq order) to the local
// history in a single transaction. For any Create or Overwrite, previous local versions for
// that object are deleted before inserting the new version.
func (vm *VersionManager) Import(versions []Version) error {
	if len(versions) == 0 {
		return nil
	}

	return vm.db.Transaction(func(tx *gorm.DB) error {
		for _, v := range versions {
			switch v.Operation {
			case OperationCreate, OperationOverwrite:
				if err := tx.Where("object_id = ?", v.ObjectId).Delete(&Version{}).Error; err != nil {
					return fmt.Errorf("delete old versions for %q: %w", v.ObjectId, err)
				}
				if err := tx.Create(&v).Error; err != nil {
					return fmt.Errorf("import create version %d: %w", v.Seq, err)
				}
				obj := Object{
					ObjectId:  v.ObjectId,
					LatestSeq: v.Seq,
					Hash:      v.Hash,
					Size:      v.Size,
					CreatedAt: v.CreatedAt,
					UpdatedAt: v.CreatedAt,
				}
				if err := tx.Save(&obj).Error; err != nil {
					return fmt.Errorf("save object %q: %w", v.ObjectId, err)
				}

			case OperationUpdate:
				if err := tx.Create(&v).Error; err != nil {
					return fmt.Errorf("import update version %d: %w", v.Seq, err)
				}
				res := tx.Model(&Object{}).
					Where("object_id = ?", v.ObjectId).
					Updates(map[string]any{
						"latest_seq": v.Seq,
						"hash":       v.Hash,
						"size":       v.Size,
						"updated_at": v.CreatedAt,
					})
				if res.Error != nil {
					return fmt.Errorf("update object %q: %w", v.ObjectId, res.Error)
				}
				if res.RowsAffected == 0 {
					return gorm.ErrRecordNotFound
				}

			case OperationDelete:
				if err := tx.Where("object_id = ?", v.ObjectId).Delete(&Object{}).Error; err != nil {
					return fmt.Errorf("delete object %q: %w", v.ObjectId, err)
				}
				if err := tx.Create(&v).Error; err != nil {
					return fmt.Errorf("import delete version %d: %w", v.Seq, err)
				}

			default:
				return fmt.Errorf("unknown operation %d for version %d", v.Operation, v.Seq)
			}
		}
		return nil
	})
}

// Close closes the underlying SQLite database.
func (vm *VersionManager) Close() error {
	sqlDB, err := vm.db.DB()
	if err != nil {
		return fmt.Errorf("get sql db: %w", err)
	}
	return sqlDB.Close()
}
