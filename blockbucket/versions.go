package versions

import (
	"errors"
	"fmt"
	"time"

	bolt "go.etcd.io/bbolt"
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
	Seq       int64     `json:"seq" msg:"seq"`
	ObjectId  string    `json:"object_id" msg:"object_id"`
	Operation Operation `json:"operation" msg:"operation"`
	Hash      string    `json:"hash" msg:"hash"`
	Size      int64     `json:"size" msg:"size"`
	CreatedAt time.Time `json:"created_at" msg:"created_at"`
}

//msgp:ignore Object
type Object struct {
	ObjectId  string    `json:"object_id"`
	LatestSeq int64     `json:"latest_seq"`
	Hash      string    `json:"hash"`
	Size      int64     `json:"size"`
	UpdatedAt time.Time `json:"updated_at"`
	CreatedAt time.Time `json:"created_at"`
}

var (
	bucketVersions    = []byte("versions")
	bucketObjects     = []byte("objects")
	bucketObjVersions = []byte("obj_versions")
)

func Open(path string) (*bolt.DB, error) {
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: 5 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("open bbolt: %w", err)
	}

	err = db.Update(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{bucketVersions, bucketObjects, bucketObjVersions} {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return fmt.Errorf("create bucket %q: %w", name, err)
			}
		}
		return nil
	})
	if err != nil {
		_ = db.Close()
		return nil, err
	}

	return db, nil
}
