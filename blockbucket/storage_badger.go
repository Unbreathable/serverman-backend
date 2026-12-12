package blockbucket

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/options"
)

var _ Storage = &BadgerStorage{}

const (
	// Chunk size we use for dynamically chunking files we get
	chunkSize = 4 << 20 // 4 MB
)

// chunkKey returns the key for a given chunk of a file.
func chunkKey(key string, version int64, chunk int32) []byte {
	return fmt.Appendf(nil, "%s\x00%08d\x00%08d", key, version, chunk)
}

// metaKey returns the key for the metadata of a file.
func metaKey(key string) []byte {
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
func (b *BadgerStorage) lockKey(key string) func() {
	h := fnv.New32a()
	h.Write([]byte(key))
	mu := &b.locks[h.Sum32()%uint32(len(b.locks))]
	mu.Lock()
	return mu.Unlock
}

func NewBadgerStorage(dir string) (*BadgerStorage, error) {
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
func (b *BadgerStorage) Put(key string, r io.Reader) (int64, error) {
	if strings.ContainsRune(key, '\x00') {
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
	var meta FileMeta
	err := item.Value(func(val []byte) error {
		_, err := meta.UnmarshalMsg(val)
		return err
	})
	return meta, err
}

func (b *BadgerStorage) getMeta(key string) (FileMeta, error) {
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

func (b *BadgerStorage) setMeta(key string, meta FileMeta) error {
	data, err := meta.MarshalMsg(nil)
	if err != nil {
		return fmt.Errorf("marshal meta: %w", err)
	}
	return b.db.Update(func(txn *badger.Txn) error {
		return txn.Set(metaKey(key), data)
	})
}

// Get implements [Storage].
func (b *BadgerStorage) Get(key string) (BlobReader, error) {
	if strings.ContainsRune(key, '\x00') {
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

// Exists implements [Storage].
func (b *BadgerStorage) Exists(key string) (bool, error) {
	if strings.ContainsRune(key, '\x00') {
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
func (b *BadgerStorage) Delete(key string) error {
	if strings.ContainsRune(key, '\x00') {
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
func (b *BadgerStorage) deleteChunks(tx *badger.Txn, key string, version int64, chunks int32) error {
	for i := range chunks {
		if err := tx.Delete(chunkKey(key, version, i)); err != nil {
			return fmt.Errorf("delete chunk %d: %w", i, err)
		}
	}
	return nil
}

// Close implements [Storage].
func (b *BadgerStorage) Close() error {
	b.cancel()
	b.wg.Wait()
	return b.db.Close()
}
