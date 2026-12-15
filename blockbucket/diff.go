package blockbucket

import (
	"encoding/hex"
	"fmt"
	"io"
	"os"

	"github.com/Unbreathable/hdiff-go"
	"github.com/zeebo/xxh3"
)

// NewHashVerifyReader wraps r so that when r reaches io.EOF, its xxh3-128 hex hash is compared
// against expectedHash (if non-empty). On mismatch, Read returns an error instead of io.EOF.
func NewHashVerifyReader(r io.Reader, expectedHash string) io.Reader {
	if expectedHash == "" {
		return r
	}
	return &hashVerifyReader{
		r:        r,
		hasher:   xxh3.New(),
		expected: expectedHash,
	}
}

type hashVerifyReader struct {
	r        io.Reader
	hasher   *xxh3.Hasher
	expected string
}

// HashFromHasher returns the hex-encoded xxh3-128 digest from h.
func HashFromHasher(h *xxh3.Hasher) string {
	sum := h.Sum128().Bytes()
	return hex.EncodeToString(sum[:])
}

func (h *hashVerifyReader) Read(p []byte) (int, error) {
	n, err := h.r.Read(p)
	if n > 0 {
		_, _ = h.hasher.Write(p[:n])
	}
	if err == io.EOF && h.expected != "" {
		if got := HashFromHasher(h.hasher); got != h.expected {
			return n, fmt.Errorf("hash mismatch: got %s, want %s", got, h.expected)
		}
	}
	return n, err
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// ApplyPatch applies the patch stored at patchKey onto targetKey in store,
// verifies expectedHash if non-empty, writes the resulting complete object back to targetKey,
// and returns the new object size in bytes.
func ApplyPatch(store Storage, targetKey, patchKey BlobKey, expectedHash string) (int64, error) {
	oldReader, err := store.Get(targetKey)
	if err != nil {
		return 0, fmt.Errorf("get target %q: %w", targetKey, err)
	}
	defer oldReader.Close()

	patchReader, err := store.Get(patchKey)
	if err != nil {
		return 0, fmt.Errorf("get patch %q: %w", patchKey, err)
	}
	defer patchReader.Close()

	pr, pw := io.Pipe()
	go func() {
		err := hdiff.PatchStream(oldReader, oldReader.Size(), patchReader, patchReader.Size(), pw, hdiff.CompressZstd)
		pw.CloseWithError(err)
	}()

	size, err := store.Put(targetKey, NewHashVerifyReader(pr, expectedHash))
	if err != nil {
		_ = pr.CloseWithError(err)
		return 0, fmt.Errorf("put patched %q: %w", targetKey, err)
	}
	return size, nil
}

// CreatePatch computes a binary patch transforming oldKey in store into the file at filePath,
// writes the patch to patchKey in store, and returns the patch size in bytes.
func CreatePatch(store Storage, oldKey BlobKey, filePath string, patchKey BlobKey) (int64, error) {
	oldReader, err := store.Get(oldKey)
	if err != nil {
		return 0, fmt.Errorf("get old %q: %w", oldKey, err)
	}
	defer oldReader.Close()

	newFile, err := os.Open(filePath)
	if err != nil {
		return 0, fmt.Errorf("open new file %q: %w", filePath, err)
	}
	defer newFile.Close()

	stat, err := newFile.Stat()
	if err != nil {
		return 0, fmt.Errorf("stat new file %q: %w", filePath, err)
	}

	pr, pw := io.Pipe()
	go func() {
		err := hdiff.DiffStream(oldReader, oldReader.Size(), newFile, stat.Size(), pw, hdiff.CompressZstd)
		pw.CloseWithError(err)
	}()

	size, err := store.Put(patchKey, pr)
	if err != nil {
		_ = pr.CloseWithError(err)
		return 0, fmt.Errorf("put patch %q: %w", patchKey, err)
	}
	return size, nil
}
