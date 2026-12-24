package blockbucket

import (
	"errors"
	"io"

	"github.com/Liphium/pgo"
)

var (
	PermStorageRead   = pgo.Perm()
	PermStorageWrite  = pgo.Perm()
	PermStorageDelete = pgo.Perm()
	PermStorageClose  = pgo.Perm()
)

var (
	// ErrInvalidKey is triggered when the key contains a null byte (\x00), which is reserved as an internal separator.
	ErrInvalidKey = errors.New("invalid key")
)

type BlobReader interface {
	io.ReadCloser
	io.ReaderAt
	Size() int64
}

type StreamPutResult struct {
	Key  BlobKey
	Hash string
	Size int64
}

type Storage interface {
	// Put should write the entire reader to the storage backend under the given key,
	// returning the number of bytes written.
	//
	// No null bytes (\x00) allowed in keys.
	Put(key BlobKey, r io.Reader) (int64, error)

	// Get should get the current version from the storage backend.
	Get(key BlobKey) (BlobReader, error)

	// GetStream streams multiple blobs into w in a single read transaction, omitting missing keys.
	GetStream(keys []BlobKey, w io.Writer) error

	// PutStream reads a stream produced by GetStream and writes each blob into storage,
	// returning the key, xxh3-128 hex hash, and size of each written blob.
	PutStream(r io.Reader) ([]StreamPutResult, error)

	// Exists reports whether a blob exists at the given key.
	Exists(key BlobKey) (bool, error)

	// Delete gets rid of the thing at the key.
	Delete(key BlobKey) error

	// DeletePrefix deletes all blobs whose key starts with prefix.
	DeletePrefix(prefix string) error

	// Close stops background tasks and closes the storage backend.
	Close() error
}
