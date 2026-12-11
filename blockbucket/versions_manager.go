package versions

import "gorm.io/gorm"

type VersionManager struct {
	db *gorm.DB
}

func NewVersionManager(db *gorm.DB) *VersionManager {
	return &VersionManager{
		db: db,
	}
}
