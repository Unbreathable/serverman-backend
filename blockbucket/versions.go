package versions

import (
	"errors"
	"fmt"
	"time"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

var ErrNotFound = errors.New("object not found")

type Operation uint8

const (
	OperationCreate Operation = iota + 1
	OperationUpdate
	OperationDelete
	OperationOverwrite
)

//go:generate msgp

//msgp:tuple Version
type Version struct {
	Seq       int64     `json:"seq" msg:"seq" gorm:"primaryKey;autoIncrement;index:idx_object_seq,priority:2"`
	ObjectId  string    `json:"object_id" msg:"object_id" gorm:"index:idx_object_seq,priority:1"`
	Operation Operation `json:"operation" msg:"operation"`
	Hash      string    `json:"hash" msg:"hash"`
	Size      int64     `json:"size" msg:"size"`
	CreatedAt time.Time `json:"created_at" msg:"created_at"`
}

//msgp:ignore Object
type Object struct {
	ObjectId  string    `json:"object_id" gorm:"primaryKey"`
	LatestSeq int64     `json:"latest_seq"`
	Hash      string    `json:"hash"`
	Size      int64     `json:"size"`
	UpdatedAt time.Time `json:"updated_at"`
	CreatedAt time.Time `json:"created_at"`
}

func Open(path string) (*gorm.DB, error) {
	db, err := gorm.Open(sqlite.Open(path), &gorm.Config{})
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}

	pragmas := []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA synchronous=NORMAL;",
		"PRAGMA busy_timeout=5000;",
		"PRAGMA foreign_keys=ON;",
	}
	for _, p := range pragmas {
		if err := db.Exec(p).Error; err != nil {
			return nil, fmt.Errorf("exec %q: %w", p, err)
		}
	}

	if err := db.AutoMigrate(&Version{}, &Object{}); err != nil {
		return nil, fmt.Errorf("auto migrate: %w", err)
	}

	return db, nil
}
