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
	Seq       uint64    `msg:"seq"`
	ObjectId  ObjectId  `msg:"object_id"`
	Operation Operation `msg:"operation"`
	PatchId   string    `msg:"patch_id"`
	Hash      string    `msg:"hash"`
	Size      int64     `msg:"size"`
	CreatedAt time.Time `msg:"created_at"`
}

// BlobKey returns the blob storage key for this version: PatchKey() for updates,
// or CompleteKey() otherwise.
func (v Version) BlobKey() BlobKey {
	if v.Operation == OperationUpdate {
		return v.PatchKey()
	}
	return v.CompleteKey()
}

// CompleteKey returns the blob storage key for the complete object ("complete:<object_id>").
func (v Version) CompleteKey() BlobKey {
	return CompleteBlobKey(v.ObjectId)
}

// PatchKey returns the blob storage key for this version's update patch ("patch:<object_id>:<patch_id>").
func (v Version) PatchKey() BlobKey {
	return PatchBlobKey(v.ObjectId, v.PatchId)
}

// IsRealFile reports whether this version refers to a regular file under the server's files directory.
func (v Version) IsRealFile() bool {
	return v.ObjectId.IsRealFile()
}

// IsVirtualFile reports whether this version refers to a virtual (non-filesystem) object.
func (v Version) IsVirtualFile() bool {
	return v.ObjectId.IsVirtualFile()
}

//msgp:tuple Object
type Object struct {
	ObjectId  ObjectId  `msg:"object_id"`
	LatestSeq uint64    `msg:"latest_seq"`
	Hash      string    `msg:"hash"`
	Size      int64     `msg:"size"`
	UpdatedAt time.Time `msg:"updated_at"`
	CreatedAt time.Time `msg:"created_at"`
}

// BlobKey returns the blob storage key for the complete contents of this object.
func (o Object) BlobKey() BlobKey {
	return CompleteBlobKey(o.ObjectId)
}

// IsRealFile reports whether this object represents a regular file under the server's files directory.
func (o Object) IsRealFile() bool {
	return o.ObjectId.IsRealFile()
}

// IsVirtualFile reports whether this object represents a virtual (non-filesystem) object.
func (o Object) IsVirtualFile() bool {
	return o.ObjectId.IsVirtualFile()
}

// FilePath resolves the on-disk destination path for a real file object under baseDir.
// Returns ErrInvalidPath if the object is not a real file, is empty, or attempts path traversal outside baseDir.
func (o Object) FilePath(baseDir string) (string, error) {
	rel, ok := strings.CutPrefix(string(o.ObjectId), ObjectPrefixFile)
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
