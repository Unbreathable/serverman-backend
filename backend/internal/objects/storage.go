package objects

import (
	"errors"
	"io"
)

var (
	// ErrInvalidKey is most likely triggered when the key contains a / or sth, cause that's forbidden.
	ErrInvalidKey = errors.New("invalid key")
)

type Storage interface {
	// Put should write the entire reader to the storage backend under the given key.
	//
	// No / allowed in keys.
	Put(key string, r io.Reader) error

	// Get should get the current version from the storage backend.
	Get(key string) (io.ReadCloser, error)

	// Delete gets rid of the thing at the key.
	Delete(key string) error

	// Close stops background tasks and closes the storage backend.
	Close() error
}
