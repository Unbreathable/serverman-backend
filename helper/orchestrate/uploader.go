package orchestrate

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/Unbreathable/serverman-backend/helper/util"
	"github.com/dgraph-io/badger/v4"
	"github.com/zeebo/xxh3"
	"resty.dev/v3"
)

var (
	PermUpload       = pgo.Perm()
	PermUploadDelete = pgo.Perm()
	PermUploadFlush  = pgo.Perm()
	PermUploadClose  = pgo.Perm()
)

const (
	uploadWorkers        = 4
	uploadBatchWindow    = 50 * time.Millisecond
	uploadLargeThreshold = 1024 << 10 // 1 MB
)

// Uploader sends local file and pending-blob changes to the server using a 4-worker BatchPool.
// Small items are staged under pending:<objectId> and coalesced into POST /batch_set; large files
// diff via PATCH (falling back to PUT if the diff exceeds 80% of file size); deletes use DELETE /*.
//
// We don't accept a context into any of the methods in this Uploader, because cancelling individual requests is really difficult in this architecture. You can cancel everything or Flush everything, but not individual requests.
type Uploader struct {
	baseURL *url.URL
	token   string
	store   blockbucket.Storage
	vm      *blockbucket.VersionManager
	client  *resty.Client

	// For managing all the uploads and keeping everything alive properly
	batcher  *util.Batcher[blockbucket.ObjectId]
	jobPool  *util.JobPool
	lockPool *util.LockPool[blockbucket.ObjectId]
}

// NewUploader creates an Uploader targeting baseURL (e.g. http://host/servers/<id>/objects).
// If batchWindow <= 0, it defaults to uploadBatchWindow (50ms).
func NewUploader(baseURL *url.URL, token string, store blockbucket.Storage, vm *blockbucket.VersionManager, batchWindow time.Duration) *Uploader {
	pgo.AllowLib("resty.dev/v3", "github.com/Unbreathable/serverman-backend/helper/util", "context", "github.com/Liphium/lutil", "sync", "golang.org/x/sync/semaphore")

	if batchWindow <= 0 {
		batchWindow = uploadBatchWindow
	}
	copied := *baseURL
	u := &Uploader{
		baseURL: &copied,
		token:   token,
		store:   store,
		vm:      vm,
		client:  resty.New(),
	}

	// Setup batcher and pool for the jobs and batching of small requests
	u.batcher = util.NewBatcher(batchWindow, int(blockbucket.MaxBatchKeys), func(ctx context.Context, ids []blockbucket.ObjectId) error {
		return u.jobPool.Do(ctx, func(ctx context.Context) error {
			return u.batchSet(ctx, ids)
		})
	})
	u.jobPool = util.NewJobPool(uploadWorkers)
	u.lockPool = util.NewLockPool[blockbucket.ObjectId](256)

	return u
}

// UploadFile uploads a file from filePath (typically a snapshot in tmp/) for objectId.
//
// Returns nil immediately if the file's hash matches the latest version in vm.
func (u *Uploader) UploadFile(objectId blockbucket.ObjectId, filePath string) error {
	pgo.Allow(blockbucket.PermStorageWrite, blockbucket.PermVersionsRead)
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/blockbucket", "github.com/Unbreathable/serverman-backend/helper/util", "github.com/zeebo/xxh3", "golang.org/x/sync/semaphore", "context", "io", "os", "sync", "time")
	pgo.Uses(PermUpload)

	unlock := u.lockPool.Lock(objectId)
	defer unlock()

	hash, size, err := hashFile(filePath)
	if err != nil {
		return fmt.Errorf("hash %s: %w", filePath, err)
	}
	if obj, err := u.vm.GetObject(objectId); err == nil && obj.Hash == hash {
		return nil
	}

	if size <= uploadLargeThreshold {
		if err := u.putFileToStore(blockbucket.PendingBlobKey(objectId), filePath); err != nil {
			return err
		}

		return u.batcher.DoOne(objectId)
	}

	return u.jobPool.Do(context.Background(), func(ctx context.Context) error {
		return u.uploadLargeFileLocked(ctx, objectId, hash, filePath, size)
	})
}

// FileUpload pairs an objectId with its on-disk path for immediate batched uploads.
type FileUpload struct {
	ObjectId blockbucket.ObjectId
	FilePath string
}

// UploadFilesImmediate uploads multiple files immediately, bypassing the coalescing batch window.
//
// Files that no longer exist on disk are deleted on the server.
func (u *Uploader) UploadFilesImmediate(files []FileUpload) []util.BatchOutput[blockbucket.ObjectId] {
	pgo.Allow(blockbucket.PermStorageWrite, blockbucket.PermVersionsRead)
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/helper/util", "github.com/zeebo/xxh3", "io", "sync", "os", "github.com/Unbreathable/serverman-backend/blockbucket")
	pgo.Uses(PermUpload)

	// Lock the entire operation
	ids := make([]blockbucket.ObjectId, len(files))
	for i, id := range files {
		ids[i] = id.ObjectId
	}
	unlock := u.lockPool.LockAll(ids...)
	defer unlock()

	outputs := []util.BatchOutput[blockbucket.ObjectId]{}

	// Handlers and there corresponding object ids
	handlerIds := make([]blockbucket.ObjectId, 0, len(files))
	handlers := make([]func(ctx context.Context) error, 0, len(files))

	small := make([]blockbucket.ObjectId, 0, len(files))
	for _, f := range files {
		info, err := os.Stat(f.FilePath)
		if err != nil {
			if os.IsNotExist(err) {
				handlerIds = append(handlerIds, f.ObjectId)
				handlers = append(handlers, func(ctx context.Context) error {
					return u.deleteLocked(ctx, f.ObjectId)
				})
				continue
			}
			outputs = append(outputs, util.BatchOutput[blockbucket.ObjectId]{
				Inputs: []blockbucket.ObjectId{f.ObjectId},
				Error:  fmt.Errorf("stat %s: %w", f.FilePath, err),
			})
			continue
		}
		if info.IsDir() {
			continue
		}

		hash, size, err := hashFile(f.FilePath)
		if err != nil {
			outputs = append(outputs, util.BatchOutput[blockbucket.ObjectId]{
				Inputs: []blockbucket.ObjectId{f.ObjectId},
				Error:  fmt.Errorf("hash %s: %w", f.FilePath, err),
			})
			continue
		}
		if obj, err := u.vm.GetObject(f.ObjectId); err == nil && obj.Hash == hash {
			continue
		}

		if size <= uploadLargeThreshold {
			if err := u.putFileToStore(blockbucket.PendingBlobKey(f.ObjectId), f.FilePath); err != nil {
				outputs = append(outputs, util.BatchOutput[blockbucket.ObjectId]{
					Inputs: []blockbucket.ObjectId{f.ObjectId},
					Error:  fmt.Errorf("write file to pending %s: %w", f.FilePath, err),
				})
				continue
			}
			small = append(small, f.ObjectId)
		} else {
			handlerIds = append(handlerIds, f.ObjectId)
			handlers = append(handlers, func(ctx context.Context) error {
				return u.uploadLargeFileLocked(ctx, f.ObjectId, hash, f.FilePath, size)
			})
		}
	}

	g := sync.WaitGroup{}

	// If there are handlers, call them
	var handlerOutputs []util.BatchOutput[blockbucket.ObjectId]
	if len(handlers) > 0 {
		g.Go(func() {
			errs := u.jobPool.DoAll(context.Background(), handlers)
			for i, err := range errs {
				if err != nil {
					handlerOutputs = append(handlerOutputs, util.BatchOutput[blockbucket.ObjectId]{
						Inputs: []blockbucket.ObjectId{handlerIds[i]},
						Error:  err,
					})
				}
			}
		})
	}

	// If there are small files, upload them immediately without waiting for the batcher window
	var smallOutputs []util.BatchOutput[blockbucket.ObjectId]
	if len(small) > 0 {
		g.Go(func() {
			if err := u.jobPool.Do(context.Background(), func(ctx context.Context) error {
				return u.batchSet(ctx, small)
			}); err != nil {
				smallOutputs = append(smallOutputs, util.BatchOutput[blockbucket.ObjectId]{
					Inputs: small,
					Error:  err,
				})
			}
		})
	}

	// Collect errors after everything ran
	g.Wait()
	outputs = append(outputs, handlerOutputs...)
	outputs = append(outputs, smallOutputs...)

	return outputs
}

// UploadPending uploads an object already staged in local storage at blockbucket.PendingBlobKey(objectId).
//
// Once confirmed by the server, it is promoted to CompleteBlobKey(objectId), removed from pending, and imported into vm.
func (u *Uploader) UploadPending(objectId blockbucket.ObjectId) error {
	pgo.Allow(blockbucket.PermStorageRead, blockbucket.PermStorageDelete, blockbucket.PermVersionsRead)
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/blockbucket", "github.com/Unbreathable/serverman-backend/helper/util", "github.com/zeebo/xxh3", "golang.org/x/sync/semaphore", "context", "sync", "time", "io")
	pgo.Uses(PermUpload)

	pendingKey := blockbucket.PendingBlobKey(objectId)
	r, err := u.store.Get(pendingKey)
	if err != nil {
		return fmt.Errorf("get pending %s: %w", objectId, err)
	}
	size := r.Size()
	hasher := xxh3.New()
	_, copyErr := io.Copy(hasher, r)
	_ = r.Close()
	if copyErr != nil {
		return fmt.Errorf("hash pending %s: %w", objectId, copyErr)
	}
	hash := blockbucket.HashFromHasher(hasher)

	if obj, err := u.vm.GetObject(objectId); err == nil && obj.Hash == hash {
		_ = u.store.Delete(pendingKey)
		return nil
	}

	if size <= uploadLargeThreshold {
		return u.batcher.DoOne(objectId)
	}

	return u.jobPool.Do(context.Background(), func(ctx context.Context) error {
		return u.uploadLargePendingLocked(ctx, objectId, hash)
	})
}

// Delete deletes objectId on the server, removes its local blobs, and imports the delete version.
func (u *Uploader) Delete(objectId blockbucket.ObjectId) error {
	pgo.AllowLib("context", "sync", "github.com/Unbreathable/serverman-backend/helper/util", "golang.org/x/sync/semaphore")
	pgo.Uses(PermUploadDelete)

	return u.jobPool.Do(context.Background(), func(ctx context.Context) error {
		return u.deleteLocked(ctx, objectId)
	})
}

// Flush immediately flushes any coalesced batch and waits for all in-flight uploads to finish.
func (u *Uploader) Flush(ctx context.Context) {
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/helper/util", "sync", "time")
	pgo.Uses(PermUploadFlush)

	u.batcher.SetImmediate(true)
	u.batcher.Flush()
	u.jobPool.Flush()
}

// Close stops the worker pool and closes the HTTP client.
func (u *Uploader) Close() error {
	pgo.AllowLib("sync", "time", "github.com/Unbreathable/serverman-backend/helper/util", "resty.dev/v3")
	pgo.Uses(PermUploadClose)

	u.batcher.Close()
	u.jobPool.Close()
	return u.client.Close()
}

func (u *Uploader) uploadLargeFileLocked(ctx context.Context, id blockbucket.ObjectId, hash, path string, size int64) error {
	pgo.Allow(blockbucket.PermStorageRead, blockbucket.PermStorageWrite, blockbucket.PermVersionsRead, blockbucket.PermVersionsWrite)
	pgo.AllowLib("net/url", "os", "resty.dev/v3", "github.com/Unbreathable/serverman-backend/blockbucket")

	completeKey := blockbucket.CompleteBlobKey(id)

	// Try diffing if we already have an older version of this object locally.
	_, vmErr := u.vm.GetObject(id)
	exists, existsErr := u.store.Exists(completeKey)
	if vmErr == nil && existsErr == nil && exists {
		patchKey := blockbucket.PendingBlobKey(id)
		patchSize, err := blockbucket.CreatePatch(u.store, completeKey, path, patchKey)
		if err == nil {
			defer func() { _ = u.store.Delete(patchKey) }()

			if patchSize <= size*80/100 {
				v, err := u.sendPatchFromStore(ctx, id, patchKey, hash)
				if err != nil {
					return err
				}
				if err := u.putFileToStore(completeKey, path); err != nil {
					return err
				}
				return u.vm.Import(v)
			}
		}
	}

	// New file, or patch > 80% of file size: upload full file via PUT.
	v, err := u.sendPutFromFile(ctx, id, path, hash)
	if err != nil {
		return err
	}
	if err := u.putFileToStore(completeKey, path); err != nil {
		return err
	}
	return u.vm.Import(v)
}

func (u *Uploader) deleteLocked(ctx context.Context, objectId blockbucket.ObjectId) error {
	pgo.Allow(blockbucket.PermStorageDelete, blockbucket.PermVersionsWrite)
	pgo.AllowLib("resty.dev/v3", "net/url", "github.com/Unbreathable/serverman-backend/blockbucket")

	resp, err := u.client.R().
		SetContext(ctx).
		SetHeader("Server-Token", u.token).
		Delete(u.baseURL.JoinPath(string(objectId)).String())
	if err != nil {
		return fmt.Errorf("delete %s: %w", objectId, err)
	}
	if resp.StatusCode() == http.StatusNotFound {
		_ = u.store.Delete(blockbucket.PendingBlobKey(objectId))
		_ = u.store.Delete(blockbucket.CompleteBlobKey(objectId))
		return nil
	}
	if resp.StatusCode() < http.StatusOK || resp.StatusCode() >= http.StatusMultipleChoices {
		return fmt.Errorf("delete %s: unexpected status %s", objectId, resp.Status())
	}

	var v blockbucket.Version
	if _, err := v.UnmarshalMsg(resp.Bytes()); err != nil {
		return fmt.Errorf("unmarshal delete version %s: %w", objectId, err)
	}
	_ = u.store.Delete(blockbucket.PendingBlobKey(objectId))
	_ = u.store.Delete(blockbucket.CompleteBlobKey(objectId))
	return u.vm.Import(v)
}

func (u *Uploader) uploadLargePendingLocked(ctx context.Context, objectId blockbucket.ObjectId, hash string) error {
	pgo.Allow(blockbucket.PermStorageRead, blockbucket.PermStorageWrite, blockbucket.PermStorageDelete, blockbucket.PermVersionsWrite)
	pgo.AllowLib("net/url", "resty.dev/v3", "github.com/Unbreathable/serverman-backend/blockbucket")

	pendingKey := blockbucket.PendingBlobKey(objectId)
	r, err := u.store.Get(pendingKey)
	if err != nil {
		return fmt.Errorf("get pending %s: %w", objectId, err)
	}
	defer r.Close()

	v, err := u.sendObject(ctx, http.MethodPut, objectId, r, hash)
	if err != nil {
		return err
	}
	if err := u.promotePending(objectId, v.Hash); err != nil {
		return err
	}
	return u.vm.Import(v)
}

func (u *Uploader) batchSet(ctx context.Context, items []blockbucket.ObjectId) error {
	pgo.Allow(blockbucket.PermStorageRead, blockbucket.PermStorageWrite, blockbucket.PermStorageDelete, blockbucket.PermVersionsWrite)
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/blockbucket", "resty.dev/v3", "net/url", "io")

	objectIds := make([]blockbucket.ObjectId, 0, len(items))
	seen := make(map[blockbucket.ObjectId]struct{}, len(items))
	for _, id := range items {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		objectIds = append(objectIds, id)
	}

	pr, pw := io.Pipe()
	go func() {
		pw.CloseWithError(u.streamPendingAsComplete(objectIds, pw))
	}()

	resp, err := u.client.R().
		SetContext(ctx).
		SetHeader("Server-Token", u.token).
		SetHeader("Content-Type", "application/octet-stream").
		SetBody(pr).
		Post(u.baseURL.JoinPath("batch_set").String())
	_ = pr.Close()
	if err != nil {
		return fmt.Errorf("batch_set: %w", err)
	}
	if resp.StatusCode() < http.StatusOK || resp.StatusCode() >= http.StatusMultipleChoices {
		return fmt.Errorf("batch_set: unexpected status %s", resp.Status())
	}

	var batchResp blockbucket.BatchSetResponse
	if _, err := batchResp.UnmarshalMsg(resp.Bytes()); err != nil {
		return fmt.Errorf("unmarshal batch_set response: %w", err)
	}

	for _, v := range batchResp.Versions {
		if err := u.promotePending(v.ObjectId, v.Hash); err != nil {
			return err
		}
	}
	if len(batchResp.Versions) > 0 {
		if err := u.vm.Import(batchResp.Versions...); err != nil {
			return fmt.Errorf("import batch_set versions: %w", err)
		}
	}
	return nil
}

// streamPendingAsComplete streams pending:<objectId> blobs framed under complete:<objectId>
// in the same wire format expected by blockbucket.Storage.PutStream.
func (u *Uploader) streamPendingAsComplete(objectIds []blockbucket.ObjectId, w io.Writer) error {
	pgo.Allow(blockbucket.PermStorageRead)
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/blockbucket", "io")

	var hdr [10]byte
	for _, objectId := range objectIds {
		r, err := u.store.Get(blockbucket.PendingBlobKey(objectId))
		if err != nil {
			if errors.Is(err, badger.ErrKeyNotFound) {
				continue
			}
			return fmt.Errorf("get pending %s: %w", objectId, err)
		}
		completeKey := blockbucket.CompleteBlobKey(objectId)
		binary.BigEndian.PutUint16(hdr[:2], uint16(len(completeKey)))
		if _, err := w.Write(hdr[:2]); err != nil {
			_ = r.Close()
			return err
		}
		if _, err := io.WriteString(w, string(completeKey)); err != nil {
			_ = r.Close()
			return err
		}
		binary.BigEndian.PutUint64(hdr[2:10], uint64(r.Size()))
		if _, err := w.Write(hdr[2:10]); err != nil {
			_ = r.Close()
			return err
		}
		_, copyErr := io.Copy(w, r)
		_ = r.Close()
		if copyErr != nil {
			return copyErr
		}
	}
	return nil
}

// promotePending copies pending:<objectId> to complete:<objectId> and deletes pending
// only if pending still matches uploadedHash. If a newer revision overwrote pending
// while the upload was in flight, pending is left intact for its own upload.
func (u *Uploader) promotePending(objectId blockbucket.ObjectId, uploadedHash string) error {
	pgo.Allow(blockbucket.PermStorageRead, blockbucket.PermStorageWrite, blockbucket.PermStorageDelete)
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/blockbucket")

	pendingKey := blockbucket.PendingBlobKey(objectId)
	r, err := u.store.Get(pendingKey)
	if err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		return fmt.Errorf("promote pending %s: %w", objectId, err)
	}
	_, putErr := u.store.Put(blockbucket.CompleteBlobKey(objectId), blockbucket.NewHashVerifyReader(r, uploadedHash))
	_ = r.Close()
	if putErr != nil {
		if strings.Contains(putErr.Error(), "hash mismatch") {
			// Newer revision arrived in pending while this upload was in flight; keep pending.
			return nil
		}
		return fmt.Errorf("write complete %s: %w", objectId, putErr)
	}
	_ = u.store.Delete(pendingKey)
	return nil
}

func (u *Uploader) sendPutFromFile(ctx context.Context, objectId blockbucket.ObjectId, filePath, hash string) (blockbucket.Version, error) {
	pgo.AllowLib("net/url", "os", "resty.dev/v3", "github.com/Unbreathable/serverman-backend/blockbucket")

	f, err := os.Open(filePath)
	if err != nil {
		return blockbucket.Version{}, fmt.Errorf("open %s: %w", filePath, err)
	}
	defer f.Close()
	return u.sendObject(ctx, http.MethodPut, objectId, f, hash)
}

func (u *Uploader) sendPatchFromStore(ctx context.Context, objectId blockbucket.ObjectId, patchKey blockbucket.BlobKey, hash string) (blockbucket.Version, error) {
	pgo.Allow(blockbucket.PermStorageRead)
	pgo.AllowLib("net/url", "resty.dev/v3", "github.com/Unbreathable/serverman-backend/blockbucket")

	r, err := u.store.Get(patchKey)
	if err != nil {
		return blockbucket.Version{}, fmt.Errorf("get patch %s: %w", patchKey, err)
	}
	defer r.Close()
	return u.sendObject(ctx, http.MethodPatch, objectId, r, hash)
}

func (u *Uploader) sendObject(ctx context.Context, method string, objectId blockbucket.ObjectId, body io.Reader, hash string) (blockbucket.Version, error) {
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/blockbucket", "resty.dev/v3", "net/url")

	req := u.client.R().
		SetContext(ctx).
		SetHeader("Server-Token", u.token).
		SetHeader("Object-Hash", hash).
		SetHeader("Content-Type", "application/octet-stream").
		SetBody(body)

	var resp *resty.Response
	var err error
	target := u.baseURL.JoinPath(string(objectId)).String()
	switch method {
	case http.MethodPut:
		resp, err = req.Put(target)
	case http.MethodPatch:
		resp, err = req.Patch(target)
	default:
		return blockbucket.Version{}, errors.New("unsupported upload method")
	}
	if err != nil {
		return blockbucket.Version{}, fmt.Errorf("%s %s: %w", method, objectId, err)
	}
	if resp.StatusCode() < http.StatusOK || resp.StatusCode() >= http.StatusMultipleChoices {
		return blockbucket.Version{}, fmt.Errorf("%s %s: unexpected status %s", method, objectId, resp.Status())
	}

	var v blockbucket.Version
	if _, err := v.UnmarshalMsg(resp.Bytes()); err != nil {
		return blockbucket.Version{}, fmt.Errorf("unmarshal version for %s: %w", objectId, err)
	}
	return v, nil
}

func (u *Uploader) putFileToStore(blobKey blockbucket.BlobKey, filePath string) error {
	pgo.Allow(blockbucket.PermStorageWrite)
	pgo.AllowLib("os", "github.com/Unbreathable/serverman-backend/blockbucket")

	f, err := os.Open(filePath)
	if err != nil {
		return fmt.Errorf("open %s: %w", filePath, err)
	}
	defer f.Close()
	_, err = u.store.Put(blobKey, f)
	return err
}

func hashFile(filePath string) (string, int64, error) {
	pgo.AllowLib("os", "io", "github.com/zeebo/xxh3", "github.com/Unbreathable/serverman-backend/blockbucket")

	f, err := os.Open(filePath)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()

	hasher := xxh3.New()
	size, err := io.Copy(hasher, f)
	if err != nil {
		return "", 0, err
	}
	return blockbucket.HashFromHasher(hasher), size, nil
}
