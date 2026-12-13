package orchestrate

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/Unbreathable/serverman-backend/helper/util"
	"github.com/dgraph-io/badger/v4"
	"github.com/zeebo/xxh3"
	"resty.dev/v3"
)

const (
	uploadWorkers        = 4
	uploadBatchWindow    = 50 * time.Millisecond
	uploadLargeThreshold = 256 << 10 // 256 KiB
)

type uploadKind uint8

const (
	uploadBatchPending uploadKind = iota + 1
	uploadLargeFile
	uploadLargePending
	uploadDelete
)

type uploadItem struct {
	kind     uploadKind
	objectId string
	filePath string // set for uploadLargeFile
	hash     string // xxh3-128 hex hash
	size     int64
}

// Uploader sends local file and pending-blob changes to the server using a 4-worker BatchPool.
// Small items are staged under pending:<objectId> and coalesced into POST /batch_set; large files
// diff via PATCH (falling back to PUT if the diff exceeds 80% of file size); deletes use DELETE /*.
type Uploader struct {
	baseURL *url.URL
	token   string
	store   blockbucket.Storage
	vm      *blockbucket.VersionManager
	client  *resty.Client
	pool    *util.BatchPool[uploadItem]

	objectLocks [256]sync.Mutex
}

// NewUploader creates an Uploader targeting baseURL (e.g. http://host/servers/<id>/objects).
// If batchWindow <= 0, it defaults to uploadBatchWindow (50ms).
func NewUploader(baseURL *url.URL, token string, store blockbucket.Storage, vm *blockbucket.VersionManager, batchWindow time.Duration) *Uploader {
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
	u.pool = util.NewBatchPool(util.BatchPoolConfig[uploadItem]{
		Workers:     uploadWorkers,
		MaxBatch:    blockbucket.MaxBatchKeys,
		BatchWindow: batchWindow,
		RunSingle:   u.runSingle,
		RunBatch:    u.runBatch,
	})
	return u
}

// UploadFile uploads a file from filePath (typically a snapshot in tmp/) for objectId.
// Returns nil immediately if the file's hash matches the latest version in vm.
func (u *Uploader) UploadFile(ctx context.Context, objectId, filePath string) error {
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
		return u.pool.Submit(ctx, uploadItem{
			kind:     uploadBatchPending,
			objectId: objectId,
			hash:     hash,
			size:     size,
		}, false)
	}

	return u.pool.Submit(ctx, uploadItem{
		kind:     uploadLargeFile,
		objectId: objectId,
		filePath: filePath,
		hash:     hash,
		size:     size,
	}, true)
}

// FileUpload pairs an objectId with its on-disk path for immediate batched uploads.
type FileUpload struct {
	ObjectId string
	FilePath string
}

// UploadFiles uploads multiple files immediately via SubmitAll (bypassing the coalescing window).
// Files that no longer exist on disk are deleted on the server.
func (u *Uploader) UploadFiles(ctx context.Context, files []FileUpload) error {
	items := make([]uploadItem, 0, len(files))
	for _, f := range files {
		info, err := os.Stat(f.FilePath)
		if err != nil {
			if os.IsNotExist(err) {
				items = append(items, uploadItem{kind: uploadDelete, objectId: f.ObjectId})
				continue
			}
			return err
		}
		if info.IsDir() {
			continue
		}

		hash, size, err := hashFile(f.FilePath)
		if err != nil {
			return fmt.Errorf("hash %s: %w", f.FilePath, err)
		}
		if obj, err := u.vm.GetObject(f.ObjectId); err == nil && obj.Hash == hash {
			continue
		}

		if size <= uploadLargeThreshold {
			if err := u.putFileToStore(blockbucket.PendingBlobKey(f.ObjectId), f.FilePath); err != nil {
				return err
			}
			items = append(items, uploadItem{
				kind:     uploadBatchPending,
				objectId: f.ObjectId,
				hash:     hash,
				size:     size,
			})
		} else {
			items = append(items, uploadItem{
				kind:     uploadLargeFile,
				objectId: f.ObjectId,
				filePath: f.FilePath,
				hash:     hash,
				size:     size,
			})
		}
	}

	return u.pool.SubmitAll(ctx, items, func(item uploadItem) bool {
		return item.kind != uploadBatchPending
	})
}

// UploadPending uploads an object already staged in local storage at blockbucket.PendingBlobKey(objectId).
// Once confirmed by the server, it is promoted to CompleteBlobKey(objectId), removed from pending, and imported into vm.
func (u *Uploader) UploadPending(ctx context.Context, objectId string) error {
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
		return u.pool.Submit(ctx, uploadItem{
			kind:     uploadBatchPending,
			objectId: objectId,
			hash:     hash,
			size:     size,
		}, false)
	}

	return u.pool.Submit(ctx, uploadItem{
		kind:     uploadLargePending,
		objectId: objectId,
		hash:     hash,
		size:     size,
	}, true)
}

// Delete deletes objectId on the server, removes its local blobs, and imports the delete version.
func (u *Uploader) Delete(ctx context.Context, objectId string) error {
	return u.pool.Submit(ctx, uploadItem{
		kind:     uploadDelete,
		objectId: objectId,
	}, true)
}

// Flush immediately flushes any coalesced batch and waits for all in-flight uploads to finish.
func (u *Uploader) Flush(ctx context.Context) error {
	return u.pool.Flush(ctx)
}

// Close stops the worker pool and closes the HTTP client.
func (u *Uploader) Close() error {
	u.pool.Close()
	return u.client.Close()
}

func (u *Uploader) lockObject(objectId string) func() {
	h := fnv.New32a()
	_, _ = h.Write([]byte(objectId))
	mu := &u.objectLocks[h.Sum32()%uint32(len(u.objectLocks))]
	mu.Lock()
	return mu.Unlock
}

func (u *Uploader) runSingle(ctx context.Context, item uploadItem) error {
	unlock := u.lockObject(item.objectId)
	defer unlock()

	switch item.kind {
	case uploadLargeFile:
		return u.uploadLargeFileLocked(ctx, item)
	case uploadLargePending:
		return u.uploadLargePendingLocked(ctx, item)
	case uploadDelete:
		return u.deleteLocked(ctx, item.objectId)
	default:
		return fmt.Errorf("unexpected single upload kind %d", item.kind)
	}
}

func (u *Uploader) uploadLargeFileLocked(ctx context.Context, item uploadItem) error {
	completeKey := blockbucket.CompleteBlobKey(item.objectId)

	// Try diffing if we already have an older version of this object locally.
	_, vmErr := u.vm.GetObject(item.objectId)
	exists, existsErr := u.store.Exists(completeKey)
	if vmErr == nil && existsErr == nil && exists {
		patchKey := blockbucket.PatchBlobKey(item.objectId, "tmp-"+item.hash)
		patchSize, err := blockbucket.CreatePatch(u.store, completeKey, item.filePath, patchKey)
		if err == nil {
			defer func() { _ = u.store.Delete(patchKey) }()

			if patchSize <= item.size*80/100 {
				v, err := u.sendPatchFromStore(ctx, item.objectId, patchKey, item.hash)
				if err != nil {
					return err
				}
				if err := u.putFileToStore(completeKey, item.filePath); err != nil {
					return err
				}
				return u.vm.Import(v)
			}
		}
	}

	// New file, or patch > 80% of file size: upload full file via PUT.
	v, err := u.sendPutFromFile(ctx, item.objectId, item.filePath, item.hash)
	if err != nil {
		return err
	}
	if err := u.putFileToStore(completeKey, item.filePath); err != nil {
		return err
	}
	return u.vm.Import(v)
}

func (u *Uploader) uploadLargePendingLocked(ctx context.Context, item uploadItem) error {
	pendingKey := blockbucket.PendingBlobKey(item.objectId)
	r, err := u.store.Get(pendingKey)
	if err != nil {
		return fmt.Errorf("get pending %s: %w", item.objectId, err)
	}
	defer r.Close()

	v, err := u.sendObject(ctx, http.MethodPut, item.objectId, r, item.hash)
	if err != nil {
		return err
	}
	if err := u.promotePending(item.objectId, v.Hash); err != nil {
		return err
	}
	return u.vm.Import(v)
}

func (u *Uploader) deleteLocked(ctx context.Context, objectId string) error {
	resp, err := u.client.R().
		SetContext(ctx).
		SetHeader("Server-Token", u.token).
		Delete(u.baseURL.JoinPath(objectId).String())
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

func (u *Uploader) runBatch(ctx context.Context, items []uploadItem) []error {
	errs := make([]error, len(items))

	objectIds := make([]string, 0, len(items))
	seen := make(map[string]struct{}, len(items))
	for _, item := range items {
		if _, ok := seen[item.objectId]; ok {
			continue
		}
		seen[item.objectId] = struct{}{}
		objectIds = append(objectIds, item.objectId)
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
		fillErrors(errs, fmt.Errorf("batch_set: %w", err))
		return errs
	}
	if resp.StatusCode() < http.StatusOK || resp.StatusCode() >= http.StatusMultipleChoices {
		fillErrors(errs, fmt.Errorf("batch_set: unexpected status %s", resp.Status()))
		return errs
	}

	var batchResp blockbucket.BatchSetResponse
	if _, err := batchResp.UnmarshalMsg(resp.Bytes()); err != nil {
		fillErrors(errs, fmt.Errorf("unmarshal batch_set response: %w", err))
		return errs
	}

	for _, v := range batchResp.Versions {
		unlock := u.lockObject(v.ObjectId)
		err := u.promotePending(v.ObjectId, v.Hash)
		unlock()
		if err != nil {
			fillErrors(errs, err)
			return errs
		}
	}
	if len(batchResp.Versions) > 0 {
		if err := u.vm.Import(batchResp.Versions...); err != nil {
			fillErrors(errs, fmt.Errorf("import batch_set versions: %w", err))
			return errs
		}
	}
	return errs
}

// streamPendingAsComplete streams pending:<objectId> blobs framed under complete:<objectId>
// in the same wire format expected by blockbucket.Storage.PutStream.
func (u *Uploader) streamPendingAsComplete(objectIds []string, w io.Writer) error {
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
		if _, err := io.WriteString(w, completeKey); err != nil {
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
func (u *Uploader) promotePending(objectId, uploadedHash string) error {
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

func (u *Uploader) sendPutFromFile(ctx context.Context, objectId, filePath, hash string) (blockbucket.Version, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return blockbucket.Version{}, fmt.Errorf("open %s: %w", filePath, err)
	}
	defer f.Close()
	return u.sendObject(ctx, http.MethodPut, objectId, f, hash)
}

func (u *Uploader) sendPatchFromStore(ctx context.Context, objectId, patchKey, hash string) (blockbucket.Version, error) {
	r, err := u.store.Get(patchKey)
	if err != nil {
		return blockbucket.Version{}, fmt.Errorf("get patch %s: %w", patchKey, err)
	}
	defer r.Close()
	return u.sendObject(ctx, http.MethodPatch, objectId, r, hash)
}

func (u *Uploader) sendObject(ctx context.Context, method, objectId string, body io.Reader, hash string) (blockbucket.Version, error) {
	req := u.client.R().
		SetContext(ctx).
		SetHeader("Server-Token", u.token).
		SetHeader("Object-Hash", hash).
		SetHeader("Content-Type", "application/octet-stream").
		SetBody(body)

	var resp *resty.Response
	var err error
	target := u.baseURL.JoinPath(objectId).String()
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

func (u *Uploader) putFileToStore(blobKey, filePath string) error {
	f, err := os.Open(filePath)
	if err != nil {
		return fmt.Errorf("open %s: %w", filePath, err)
	}
	defer f.Close()
	_, err = u.store.Put(blobKey, f)
	return err
}

func hashFile(filePath string) (string, int64, error) {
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
