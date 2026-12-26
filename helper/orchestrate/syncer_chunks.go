package orchestrate

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"time"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/dgraph-io/badger/v4"
)

const (
	chunkOpGet      = 1
	chunkOpPut      = 2
	chunkOpDelete   = 3
	chunkOpBatchGet = 4
	chunkOpBatchPut = 5

	chunkStatusOK       = 0
	chunkStatusNotFound = 1
	chunkStatusError    = 2
)

var _ Syncer = &ChunkSyncer{}

type ChunkSyncer struct {
	serverDir  string
	sockPath   string
	vm         *blockbucket.VersionManager
	storage    blockbucket.Storage
	downloader *Downloader
	uploader   *Uploader

	onError  func(error)
	uploadWg sync.WaitGroup
}

// Start implements [Syncer].
func (e *ChunkSyncer) Start(ctx context.Context, onError func(error)) error {
	pgo.AllowLib("os", "net", "context")

	e.onError = onError

	sockPath := e.sockPath
	_ = os.Remove(sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		return err
	}

	stopClose := context.AfterFunc(ctx, func() { _ = ln.Close() })

	errChan := make(chan error, 1)
	go func() {
		defer close(errChan)
		defer stopClose()
		defer os.Remove(sockPath)
		defer ln.Close()

		for {
			conn, err := ln.Accept()
			if err != nil {
				if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
					return
				}
				log.Error("accept chunks conn", "err", err)
				continue
			}

			go e.handleConnection(ctx, conn)
		}
	}()

	return nil
}

// Flush implements [Syncer]. It flushes the uploader's batch window so pending
// chunk uploads dispatch immediately, then waits for all in-flight chunk upload
// goroutines to finish (or ctx to be canceled).
func (e *ChunkSyncer) Flush(ctx context.Context) error {
	pgo.Allow(PermUploadFlush)
	pgo.AllowLib("sync", "time", "github.com/Unbreathable/serverman-backend/helper/util")

	if e.uploader != nil {
		e.uploader.Flush(ctx)
	}

	done := make(chan struct{})
	go func() {
		e.uploadWg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *ChunkSyncer) handleConnection(ctx context.Context, c net.Conn) {
	pgo.AllowLib("context", "bufio", "io", "log/slog")

	defer c.Close()

	stopClose := context.AfterFunc(ctx, func() { _ = c.Close() })
	defer stopClose()

	r := bufio.NewReaderSize(c, 64<<10)
	w := bufio.NewWriterSize(c, 64<<10)
	var writeMu sync.Mutex

	writeResp := func(reqID uint32, status byte, payload func(*bufio.Writer) error) {
		writeMu.Lock()
		defer writeMu.Unlock()

		var hdr [5]byte
		binary.BigEndian.PutUint32(hdr[:4], reqID)
		hdr[4] = status
		if _, err := w.Write(hdr[:]); err != nil {
			return
		}
		if payload != nil {
			if err := payload(w); err != nil {
				return
			}
		}
		_ = w.Flush()
	}

	for {
		var hdr [5]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) && ctx.Err() == nil {
				log.Warn("chunk socket read error", "err", err)
			}
			return
		}

		op := hdr[0]
		reqID := binary.BigEndian.Uint32(hdr[1:5])

		count := 1
		if op == chunkOpBatchGet || op == chunkOpBatchPut {
			var countBuf [2]byte
			if _, err := io.ReadFull(r, countBuf[:]); err != nil {
				return
			}
			count = int(binary.BigEndian.Uint16(countBuf[:]))
		}

		keys := make([]blockbucket.ObjectId, count)
		var datas [][]byte
		if op == chunkOpPut || op == chunkOpBatchPut {
			datas = make([][]byte, count)
		}

		for i := range count {
			var keyLenBuf [2]byte
			if _, err := io.ReadFull(r, keyLenBuf[:]); err != nil {
				return
			}
			keyBytes := make([]byte, binary.BigEndian.Uint16(keyLenBuf[:]))
			if _, err := io.ReadFull(r, keyBytes); err != nil {
				return
			}
			keys[i] = blockbucket.ObjectId(keyBytes)

			if datas != nil {
				var dataLenBuf [4]byte
				if _, err := io.ReadFull(r, dataLenBuf[:]); err != nil {
					return
				}
				dataLen := binary.BigEndian.Uint32(dataLenBuf[:])
				if int64(dataLen) > blockbucket.MaxFileSize {
					return
				}
				buf := make([]byte, dataLen)
				if _, err := io.ReadFull(r, buf); err != nil {
					return
				}
				datas[i] = buf
			}
		}

		go func(op byte, reqID uint32, keys []blockbucket.ObjectId, datas [][]byte) {
			switch op {
			case chunkOpGet:
				data, found, err := e.getChunk(ctx, keys[0])
				if err != nil {
					log.Error("chunk get failed", "key", keys[0], "err", err)
					writeResp(reqID, chunkStatusError, nil)
					return
				}
				if !found {
					writeResp(reqID, chunkStatusNotFound, nil)
					return
				}
				writeResp(reqID, chunkStatusOK, func(w *bufio.Writer) error {
					return writeBytesFrame(w, data)
				})

			case chunkOpBatchGet:
				results, err := e.batchGetChunks(ctx, keys)
				if err != nil {
					log.Error("chunk batch_get failed", "count", len(keys), "err", err)
					writeResp(reqID, chunkStatusError, nil)
					return
				}
				writeResp(reqID, chunkStatusOK, func(w *bufio.Writer) error {
					var cnt [2]byte
					binary.BigEndian.PutUint16(cnt[:], uint16(len(results)))
					if _, err := w.Write(cnt[:]); err != nil {
						return err
					}
					for _, data := range results {
						if data == nil {
							if err := w.WriteByte(0); err != nil {
								return err
							}
							continue
						}
						if err := w.WriteByte(1); err != nil {
							return err
						}
						if err := writeBytesFrame(w, data); err != nil {
							return err
						}
					}
					return nil
				})

			case chunkOpPut, chunkOpBatchPut:
				if err := e.putChunks(ctx, keys, datas); err != nil {
					log.Error("chunk put failed", "count", len(keys), "err", err)
					writeResp(reqID, chunkStatusError, nil)
					return
				}
				writeResp(reqID, chunkStatusOK, nil)

			case chunkOpDelete:
				if err := e.deleteChunk(ctx, keys[0]); err != nil {
					log.Error("chunk delete failed", "key", keys[0], "err", err)
					writeResp(reqID, chunkStatusError, nil)
					return
				}
				writeResp(reqID, chunkStatusOK, nil)

			default:
				writeResp(reqID, chunkStatusError, nil)
			}
		}(op, reqID, keys, datas)
	}
}

func (e *ChunkSyncer) readLocalChunk(objectId blockbucket.ObjectId) ([]byte, bool, error) {
	pgo.Allow(blockbucket.PermStorageRead)
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/blockbucket", "io")

	for _, key := range []blockbucket.BlobKey{objectId.PendingKey(), objectId.CompleteKey()} {
		r, err := e.storage.Get(key)
		if err != nil {
			if errors.Is(err, badger.ErrKeyNotFound) {
				continue
			}
			return nil, false, err
		}
		data, readErr := io.ReadAll(r)
		_ = r.Close()
		if readErr != nil {
			return nil, false, readErr
		}
		return data, true, nil
	}
	return nil, false, nil
}

func (e *ChunkSyncer) getChunk(ctx context.Context, objectId blockbucket.ObjectId) ([]byte, bool, error) {
	pgo.Allow(PermDownload, blockbucket.PermStorageRead, blockbucket.PermVersionsRead)
	pgo.AllowLib("context", "sync", "time", "github.com/Unbreathable/serverman-backend/blockbucket", "github.com/Unbreathable/serverman-backend/helper/util", "golang.org/x/sync/semaphore")

	if data, ok, err := e.readLocalChunk(objectId); err != nil || ok {
		return data, ok, err
	}

	obj, err := e.vm.GetObject(objectId)
	if err != nil {
		if errors.Is(err, blockbucket.ErrNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}

	if err := e.downloader.Download(ctx, DownloadRequest{
		Key:          obj.BlobKey(),
		ExpectedHash: obj.Hash,
		Batch:        true,
	}); err != nil {
		return nil, false, fmt.Errorf("download chunk %s: %w", objectId, err)
	}

	return e.readLocalChunk(objectId)
}

func (e *ChunkSyncer) batchGetChunks(_ context.Context, keys []blockbucket.ObjectId) ([][]byte, error) {
	pgo.Allow(PermDownload, blockbucket.PermStorageRead, blockbucket.PermVersionsRead)
	pgo.AllowLib("sync", "github.com/Unbreathable/serverman-backend/blockbucket")

	results := make([][]byte, len(keys))
	var missingIdx []int
	var reqs []DownloadRequest

	for i, objectId := range keys {
		data, ok, err := e.readLocalChunk(objectId)
		if err != nil {
			return nil, err
		}
		if ok {
			results[i] = data
			continue
		}

		obj, err := e.vm.GetObject(objectId)
		if err != nil {
			if errors.Is(err, blockbucket.ErrNotFound) {
				continue
			}
			return nil, err
		}
		missingIdx = append(missingIdx, i)
		reqs = append(reqs, DownloadRequest{
			Key:          obj.BlobKey(),
			ExpectedHash: obj.Hash,
			Batch:        true,
		})
	}

	if len(reqs) > 0 {
		if outputs := e.downloader.DownloadAll(reqs); len(outputs) > 0 {
			return nil, fmt.Errorf("batch download chunks: %w", outputs[0].Error)
		}
		for _, idx := range missingIdx {
			data, ok, err := e.readLocalChunk(keys[idx])
			if err != nil {
				return nil, err
			}
			if ok {
				results[idx] = data
			}
		}
	}

	return results, nil
}

func (e *ChunkSyncer) putChunks(ctx context.Context, keys []blockbucket.ObjectId, datas [][]byte) error {
	pgo.Allow(blockbucket.PermStorageWrite)
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/blockbucket", "sync")

	for i, objectId := range keys {
		if _, err := e.storage.Put(objectId.PendingKey(), bytes.NewReader(datas[i])); err != nil {
			return fmt.Errorf("stage chunk %s: %w", objectId, err)
		}
	}
	// Upload asynchronously so MC's IO thread gets an immediate ACK;
	// Uploader coalesces pending chunks into batch_set. Retry with backoff on error.
	for _, objectId := range keys {
		e.uploadWg.Add(1)
		go func(id blockbucket.ObjectId) {
			defer e.uploadWg.Done()
			for attempt := 1; ; attempt++ {
				err := e.uploader.UploadPending(id)
				if err == nil || errors.Is(err, badger.ErrKeyNotFound) || ctx.Err() != nil {
					return
				}
				backoff := min(time.Duration(attempt)*2*time.Second, syncMaxBackoff)
				log.Warn("upload pending chunk failed, retrying", "key", id, "backoff", backoff, "err", err)
				timer := time.NewTimer(backoff)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					return
				}
			}
		}(objectId)
	}
	return nil
}

func (e *ChunkSyncer) deleteChunk(_ context.Context, objectId blockbucket.ObjectId) error {
	pgo.Allow(blockbucket.PermStorageDelete, PermUploadDelete)
	pgo.AllowLib("context", "sync", "github.com/Unbreathable/serverman-backend/blockbucket", "github.com/Unbreathable/serverman-backend/helper/util", "golang.org/x/sync/semaphore")

	_ = e.storage.Delete(objectId.PendingKey())
	_ = e.storage.Delete(objectId.CompleteKey())
	return e.uploader.Delete(objectId)
}

func writeBytesFrame(w *bufio.Writer, data []byte) error {
	pgo.AllowLib("bufio")

	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(data)))
	if _, err := w.Write(lenBuf[:]); err != nil {
		return err
	}
	_, err := w.Write(data)
	return err
}
