package blockbucket

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/Liphium/pgo"
	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/options"
	"github.com/zeebo/xxh3"
)

var _ Storage = &BadgerStorage{}

const (
	// Chunk size we use for dynamically chunking files we get
	chunkSize = 4 << 20 // 4 MB
)

// chunkKey returns the key for a given chunk of a file.
func chunkKey(key BlobKey, version int64, chunk int32) []byte {
	return fmt.Appendf(nil, "%s\x00%08d\x00%08d", key, version, chunk)
}

// metaKey returns the key for the metadata of a file.
func metaKey(key BlobKey) []byte {
	return []byte(key)
}

//go:generate msgp

//msgp:tuple FileMeta
type FileMeta struct {
	Chunks  int32
	Version int64
	Size    int64
}

// Storage implementation using BadgerDB v4 (WiscKey value log).
//
// Large values are chunked and streamed through readers/writers to keep memory usage bounded.
//
//msgp:ignore BadgerStorage
type BadgerStorage struct {
	db     *badger.DB
	cancel context.CancelFunc
	locks  [256]sync.Mutex // lock pool for fast key-based locks
	wg     sync.WaitGroup
}

// lockKey locks the mutex for this specific key and returns the unlock the mutex for the given key.
func (b *BadgerStorage) lockKey(key BlobKey) func() {
	pgo.AllowLib("sync")

	h := fnv.New32a()
	h.Write([]byte(key))
	mu := &b.locks[h.Sum32()%uint32(len(b.locks))]
	mu.Lock()
	return mu.Unlock
}

func NewBadgerStorage(dir string) (*BadgerStorage, error) {
	pgo.AllowLib("os", "github.com/dgraph-io/badger/v4", "context", "sync")

	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create storage dir: %w", err)
	}

	opts := badger.DefaultOptions(dir).
		WithLogger(nil).
		WithCompression(options.None).
		WithValueThreshold(1024).
		WithValueLogFileSize(64 << 20) // Lower size, can increase dynamically anyway

	db, err := badger.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("open badger: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	s := &BadgerStorage{
		db:     db,
		cancel: cancel,
	}

	s.wg.Add(1)
	go s.gcLoop(ctx)

	return s, nil
}

// gcLoop starts the garbage collection loop. We compact the entire thing every 30 seconds since we expect high throughput on chunks generally.
func (b *BadgerStorage) gcLoop(ctx context.Context) {
	pgo.AllowLib("time", "github.com/dgraph-io/badger/v4")

	defer b.wg.Done()

	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for ctx.Err() == nil {
				if err := b.db.RunValueLogGC(0.5); err != nil {
					break
				}
			}
		}
	}
}

// Put implements [Storage].
//
// key cannot contain null bytes (\x00), we use those for the actual parts.
//
// This method is concurrency safe.
func (b *BadgerStorage) Put(key BlobKey, r io.Reader) (int64, error) {
	pgo.AllowLib("io", "sync", "github.com/dgraph-io/badger/v4", "github.com/tinylib/msgp/msgp")
	pgo.Uses(PermStorageWrite)

	if strings.ContainsRune(string(key), '\x00') {
		return 0, ErrInvalidKey
	}

	// Lock this key to make sure we get the best performance still
	unlock := b.lockKey(key)
	defer unlock()

	committed := false
	version := int64(1)
	deleteUntil := int32(-1)
	if meta, err := b.getMeta(key); err == nil {
		version = meta.Version + 1
		deleteUntil = meta.Chunks
	} else if !errors.Is(err, badger.ErrKeyNotFound) {
		return 0, fmt.Errorf("get meta: %w", err)
	}

	size := int64(0)
	chunk := int32(0)
	buffer := make([]byte, chunkSize)

	// Delete current if not committed on best effort basis
	defer func() {
		if !committed && chunk > 0 {
			_ = b.db.Update(func(tx *badger.Txn) error {
				return b.deleteChunks(tx, key, version, chunk)
			})
		}
	}()

	for {
		n, err := io.ReadFull(r, buffer)
		if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {

			// If we get EOF directly, it means we don't have any new data and have read everything
			if errors.Is(err, io.EOF) {
				break
			}

			// Otherwise, just return the error since there is probably something wrong with the stream
			return 0, err
		}
		size += int64(n)

		// Write + delete (if needed)
		if err := b.db.Update(func(tx *badger.Txn) error {

			toWrite := buffer
			if n != chunkSize {
				toWrite = buffer[:n]
			}
			if err := tx.Set(chunkKey(key, version, chunk), toWrite); err != nil {
				return fmt.Errorf("write chunk %d: %w", chunk, err)
			}

			return nil
		}); err != nil {
			return 0, err
		}
		chunk++

		// When the chunk wasn't fully complete, don't call the reader again, just flush the batch and return
		if errors.Is(err, io.ErrUnexpectedEOF) {
			break
		}
	}

	// Set the new meta to switch over to the new version.
	if err := b.setMeta(key, FileMeta{
		Chunks:  chunk,
		Version: version,
		Size:    size,
	}); err != nil {
		return 0, fmt.Errorf("set meta: %w", err)
	}
	committed = true

	// Delete old chunks
	if deleteUntil <= 0 {
		return size, nil
	}
	if err := b.db.Update(func(tx *badger.Txn) error {
		return b.deleteChunks(tx, key, version-1, deleteUntil)
	}); err != nil {
		return 0, err
	}
	return size, nil
}

func unmarshalMeta(item *badger.Item) (FileMeta, error) {
	pgo.AllowLib("github.com/dgraph-io/badger/v4")

	var meta FileMeta
	err := item.Value(func(val []byte) error {
		_, err := meta.UnmarshalMsg(val)
		return err
	})
	return meta, err
}

func (b *BadgerStorage) getMeta(key BlobKey) (FileMeta, error) {
	pgo.AllowLib("github.com/dgraph-io/badger/v4")

	var meta FileMeta
	err := b.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(metaKey(key))
		if err != nil {
			return err
		}
		meta, err = unmarshalMeta(item)
		return err
	})
	return meta, err
}

func (b *BadgerStorage) setMeta(key BlobKey, meta FileMeta) error {
	pgo.AllowLib("github.com/dgraph-io/badger/v4", "github.com/tinylib/msgp/msgp")

	data, err := meta.MarshalMsg(nil)
	if err != nil {
		return fmt.Errorf("marshal meta: %w", err)
	}
	return b.db.Update(func(txn *badger.Txn) error {
		return txn.Set(metaKey(key), data)
	})
}

// Get implements [Storage].
func (b *BadgerStorage) Get(key BlobKey) (BlobReader, error) {
	pgo.AllowLib("github.com/dgraph-io/badger/v4")
	pgo.Uses(PermStorageRead)

	if strings.ContainsRune(string(key), '\x00') {
		return nil, ErrInvalidKey
	}

	txn := b.db.NewTransaction(false)

	item, err := txn.Get(metaKey(key))
	if err != nil {
		txn.Discard()
		return nil, fmt.Errorf("get meta: %w", err)
	}

	meta, err := unmarshalMeta(item)
	if err != nil {
		txn.Discard()
		return nil, fmt.Errorf("unmarshal meta: %w", err)
	}

	return &chunkReader{
		txn:         txn,
		key:         key,
		version:     meta.Version,
		totalChunks: meta.Chunks,
		size:        meta.Size,
	}, nil
}

// GetStream implements [Storage].
//
// Each found key is written as a length-prefixed frame:
// [uint16 keyLen][key bytes][int64 valSize][val bytes].
func (b *BadgerStorage) GetStream(keys []BlobKey, w io.Writer) error {
	pgo.AllowLib("github.com/dgraph-io/badger/v4")
	pgo.Uses(PermStorageRead)

	seen := make(map[BlobKey]struct{}, len(keys))
	var hdr [10]byte

	return b.db.View(func(tx *badger.Txn) error {
		for _, key := range keys {
			if strings.ContainsRune(string(key), '\x00') || len(key) > MaxObjectIdLength {
				return ErrInvalidKey
			}
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}

			metaItem, err := tx.Get(metaKey(key))
			if err != nil {
				if errors.Is(err, badger.ErrKeyNotFound) {
					continue
				}
				return err
			}

			meta, err := unmarshalMeta(metaItem)
			if err != nil {
				return fmt.Errorf("unmarshal meta %q: %w", key, err)
			}

			binary.BigEndian.PutUint16(hdr[:2], uint16(len(key)))
			if _, err := w.Write(hdr[:2]); err != nil {
				return err
			}
			if _, err := io.WriteString(w, string(key)); err != nil {
				return err
			}
			binary.BigEndian.PutUint64(hdr[2:10], uint64(meta.Size))
			if _, err := w.Write(hdr[2:10]); err != nil {
				return err
			}

			for i := int32(0); i < meta.Chunks; i++ {
				chunkItem, err := tx.Get(chunkKey(key, meta.Version, i))
				if err != nil {
					return fmt.Errorf("get chunk %d for %q: %w", i, key, err)
				}
				if err := chunkItem.Value(func(val []byte) error {
					_, err := w.Write(val)
					return err
				}); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// PutStream implements [Storage].
func (b *BadgerStorage) PutStream(r io.Reader) ([]StreamPutResult, error) {
	pgo.AllowLib("github.com/dgraph-io/badger/v4", "github.com/zeebo/xxh3", "io", "github.com/tinylib/msgp/msgp")
	pgo.Uses(PermStorageWrite)

	var lenBuf [2]byte
	var sizeBuf [8]byte

	wb := b.db.NewWriteBatch()
	defer wb.Cancel()

	// Track latest version/chunks for keys written within this batch in case a key repeats.
	inBatch := make(map[BlobKey]FileMeta)
	hasher := xxh3.New()
	var results []StreamPutResult

	for {
		if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}

		keyLen := binary.BigEndian.Uint16(lenBuf[:])
		keyBytes := make([]byte, keyLen)
		if _, err := io.ReadFull(r, keyBytes); err != nil {
			return nil, err
		}
		key := BlobKey(keyBytes)
		if strings.ContainsRune(string(key), '\x00') {
			return nil, ErrInvalidKey
		}

		if _, err := io.ReadFull(r, sizeBuf[:]); err != nil {
			return nil, err
		}
		valSize := int64(binary.BigEndian.Uint64(sizeBuf[:]))
		if valSize < 0 {
			return nil, fmt.Errorf("invalid stream value size: %d", valSize)
		}

		version := int64(1)
		deleteUntil := int32(-1)
		if prev, ok := inBatch[key]; ok {
			version = prev.Version + 1
			deleteUntil = prev.Chunks
		} else if meta, err := b.getMeta(key); err == nil {
			version = meta.Version + 1
			deleteUntil = meta.Chunks
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return nil, fmt.Errorf("get meta %q: %w", key, err)
		}

		hasher.Reset()
		remaining := valSize
		chunk := int32(0)
		for remaining > 0 {
			toRead := min(remaining, int64(chunkSize))
			chunkBuf := make([]byte, toRead)
			if _, err := io.ReadFull(r, chunkBuf); err != nil {
				return nil, err
			}
			_, _ = hasher.Write(chunkBuf)
			if err := wb.Set(chunkKey(key, version, chunk), chunkBuf); err != nil {
				return nil, fmt.Errorf("write chunk %d for %q: %w", chunk, key, err)
			}
			remaining -= toRead
			chunk++
		}

		meta := FileMeta{
			Chunks:  chunk,
			Version: version,
			Size:    valSize,
		}
		metaBytes, err := meta.MarshalMsg(nil)
		if err != nil {
			return nil, fmt.Errorf("marshal meta %q: %w", key, err)
		}
		if err := wb.Set(metaKey(key), metaBytes); err != nil {
			return nil, fmt.Errorf("write meta %q: %w", key, err)
		}
		inBatch[key] = meta

		for i := int32(0); i < deleteUntil; i++ {
			if err := wb.Delete(chunkKey(key, version-1, i)); err != nil {
				return nil, fmt.Errorf("delete old chunk %d for %q: %w", i, key, err)
			}
		}

		results = append(results, StreamPutResult{
			Key:  key,
			Hash: HashFromHasher(hasher),
			Size: valSize,
		})
	}

	if err := wb.Flush(); err != nil {
		return nil, err
	}
	return results, nil
}

// Exists implements [Storage].
func (b *BadgerStorage) Exists(key BlobKey) (bool, error) {
	pgo.AllowLib("github.com/dgraph-io/badger/v4")
	pgo.Uses(PermStorageRead)

	if strings.ContainsRune(string(key), '\x00') {
		return false, ErrInvalidKey
	}

	_, err := b.getMeta(key)
	if err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// Delete implements [Storage].
func (b *BadgerStorage) Delete(key BlobKey) error {
	pgo.AllowLib("github.com/dgraph-io/badger/v4", "sync")
	pgo.Uses(PermStorageDelete)

	if strings.ContainsRune(string(key), '\x00') {
		return ErrInvalidKey
	}

	unlock := b.lockKey(key)
	defer unlock()

	meta, err := b.getMeta(key)
	if err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		return fmt.Errorf("get meta: %w", err)
	}

	return b.db.Update(func(tx *badger.Txn) error {
		if err := tx.Delete(metaKey(key)); err != nil {
			return fmt.Errorf("delete meta: %w", err)
		}
		return b.deleteChunks(tx, key, meta.Version, meta.Chunks)
	})
}

// deleteChunks deletes everything of a file until chunks (parameter) within the given transaction.
func (b *BadgerStorage) deleteChunks(tx *badger.Txn, key BlobKey, version int64, chunks int32) error {
	pgo.AllowLib("github.com/dgraph-io/badger/v4")

	for i := range chunks {
		if err := tx.Delete(chunkKey(key, version, i)); err != nil {
			return fmt.Errorf("delete chunk %d: %w", i, err)
		}
	}
	return nil
}

// DeletePrefix implements [Storage].
func (b *BadgerStorage) DeletePrefix(prefix string) error {
	pgo.AllowLib("github.com/dgraph-io/badger/v4")
	pgo.Uses(PermStorageDelete)

	if prefix == "" || strings.ContainsRune(prefix, '\x00') {
		return ErrInvalidKey
	}
	return b.db.DropPrefix([]byte(prefix))
}

// Close implements [Storage].
func (b *BadgerStorage) Close() error {
	pgo.AllowLib("sync", "github.com/dgraph-io/badger/v4")
	pgo.Uses(PermStorageClose)

	b.cancel()
	b.wg.Wait()
	return b.db.Close()
}
