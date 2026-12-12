package blockbucket

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	bolt "go.etcd.io/bbolt"
)

var (
	ErrNotFound    = errors.New("object not found")
	ErrInvalidPath = errors.New("invalid object file path")
)

type Operation uint8

const (
	OperationCreate Operation = iota + 1
	OperationUpdate
	OperationDelete
)

//go:generate msgp

//msgp:tuple Version
type Version struct {
	Seq       uint64    `json:"seq" msg:"seq"`
	ObjectId  string    `json:"object_id" msg:"object_id"`
	Operation Operation `json:"operation" msg:"operation"`
	Hash      string    `json:"hash" msg:"hash"`
	Size      int64     `json:"size" msg:"size"`
	CreatedAt time.Time `json:"created_at" msg:"created_at"`
}

// BlobKey returns the blob storage key for this version: PatchKey() for updates,
// or CompleteKey() otherwise.
func (v Version) BlobKey() string {
	if v.Operation == OperationUpdate {
		return v.PatchKey()
	}
	return v.CompleteKey()
}

// CompleteKey returns the blob storage key for the complete object ("complete:<object_id>").
func (v Version) CompleteKey() string {
	return CompleteBlobKey(v.ObjectId)
}

// PatchKey returns the blob storage key for this version's update patch ("patch:<object_id>:<hash>").
func (v Version) PatchKey() string {
	return PatchBlobKey(v.ObjectId, v.Hash)
}

// IsRealFile reports whether this version refers to a regular file under the server's files directory.
func (v Version) IsRealFile() bool {
	return IsRealFileId(v.ObjectId)
}

// IsVirtualFile reports whether this version refers to a virtual (non-filesystem) object.
func (v Version) IsVirtualFile() bool {
	return IsVirtualFileId(v.ObjectId)
}

//msgp:tuple Object
type Object struct {
	ObjectId  string    `json:"object_id" msg:"object_id"`
	LatestSeq uint64    `json:"latest_seq" msg:"latest_seq"`
	Hash      string    `json:"hash" msg:"hash"`
	Size      int64     `json:"size" msg:"size"`
	UpdatedAt time.Time `json:"updated_at" msg:"updated_at"`
	CreatedAt time.Time `json:"created_at" msg:"created_at"`
}

// BlobKey returns the blob storage key for the complete contents of this object.
func (o Object) BlobKey() string {
	return CompleteBlobKey(o.ObjectId)
}

// IsRealFile reports whether this object represents a regular file under the server's files directory.
func (o Object) IsRealFile() bool {
	return IsRealFileId(o.ObjectId)
}

// IsVirtualFile reports whether this object represents a virtual (non-filesystem) object.
func (o Object) IsVirtualFile() bool {
	return IsVirtualFileId(o.ObjectId)
}

// FilePath resolves the on-disk destination path for a real file object under baseDir.
// Returns ErrInvalidPath if the object is not a real file, is empty, or attempts path traversal outside baseDir.
func (o Object) FilePath(baseDir string) (string, error) {
	rel, ok := strings.CutPrefix(o.ObjectId, PrefixFile)
	if !ok || rel == "" {
		return "", ErrInvalidPath
	}

	cleaned := filepath.Clean(filepath.FromSlash(rel))
	if cleaned == "." || cleaned == ".." || filepath.IsAbs(cleaned) || strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) {
		return "", ErrInvalidPath
	}

	return filepath.Join(baseDir, cleaned), nil
}

var (
	bucketVersions = []byte("versions")
	bucketObjects  = []byte("objects")

	// bucketObjVersions is a key-only index (value is nil) with keys formatted as
	// "<objectId>\x00<8-byte big-endian seq>" for fast prefix iteration by objectId.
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
