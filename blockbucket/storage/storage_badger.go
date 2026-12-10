package storage

import (
	"bytes"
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
)

var _ Storage = &BadgerStorage{}

const (
	// Chunk size we use for dynamically chunking files we get
	chunkSize = 4 << 20 // 4 MB
)

// chunkKey returns the key for a given chunk of a file.
func chunkKey(key string, chunk int32, version int32) []byte {
	return fmt.Appendf(nil, "%s/%d/%08d", key, version, chunk)
}

// metaKey returns the key for the metadata of a file.
func metaKey(key string) []byte {
	return []byte(key)
}

//go:generate msgp

//msgp:tuple FileMeta
type FileMeta struct {
	Finished bool
	Chunks   int32
	Version  int32
	Size     int64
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
// key can not contain slashes, we use those for the actual parts.
//
// This method is concurrency safe.
func (b *BadgerStorage) Put(key string, r io.Reader) error {
	if strings.Contains(key, "/") {
		return ErrInvalidKey
	}

	// Lock this key to make sure we get the best performance still
	unlock := b.lockKey(key)
	defer unlock()

	version := int32(1)
	deleteUntil := int32(-1)
	if meta, err := b.getMeta(key); err == nil {
		version = meta.Version + 1
		deleteUntil = meta.Chunks
	}

	chunk := 0
	buffer := make([]byte, chunkSize)
	for !readFinished || chunk {

		// TODO: Rewrite this loop

		n, err := io.ReadFull(r, buffer)
		if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {

			// If we get EOF directly, it means we don't have any new data and have read everything
			if errors.Is(err, io.EOF) {
				return batch.Flush()
			}

			// Otherwise, just return the error since there is probably something wrong with the stream
			return err
		}

		// Write till n
		if n == chunkSize {
			if err := batch.Set(chunkKey(key, chunk), bytes.Clone(buffer)); err != nil {
				return fmt.Errorf("write chunk %d: %w", chunk, err)
			}
		} else {
			if err := batch.Set(chunkKey(key, chunk), bytes.Clone(buffer[:n])); err != nil {
				return fmt.Errorf("write chunk %d: %w", chunk, err)
			}
		}

		// When the chunk wasn't fully complete, don't call the reader again, just flush the batch and return
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return batch.Flush()
		}
		chunk++
	}

	// TODO: Add new meta

	return nil
}

func (b *BadgerStorage) getMeta(key string) (FileMeta, error) {
	var meta FileMeta
	err := b.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(metaKey(key))
		if err != nil {
			return err
		}
		return item.Value(func(val []byte) error {
			_, err := meta.UnmarshalMsg(val)
			return err
		})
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
func (b *BadgerStorage) Get(key string) (io.ReadCloser, error) {
	panic("unimplemented")
}

// Delete implements [Storage].
func (b *BadgerStorage) Delete(key string) error {
	panic("unimplemented")
}

// Close implements [Storage].
func (b *BadgerStorage) Close() error {
	b.cancel()
	b.wg.Wait()
	return b.db.Close()
}
