package orchestrate

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/Unbreathable/serverman-backend/helper/util"
	"resty.dev/v3"
)

var (
	PermDownload      = pgo.Perm()
	PermDownloadClose = pgo.Perm()
)

const (
	downloadWorkers        = 4
	downloadBatchWindow    = 50 * time.Millisecond
	downloadLargeThreshold = 1024 << 10 // 1 MB
)

// DownloadRequest describes a single blob to fetch into local storage.
type DownloadRequest struct {
	Key          blockbucket.BlobKey // blob key (e.g. v.BlobKey())
	ExpectedHash string              // optional xxh3-128 hex hash; verified if non-empty
	Batch        bool                // If this file should be downloaded in the batcher or directly from the server
}

type inflightDownload struct {
	hash string
	done chan struct{}
	err  error
}

// Downloader fetches objects from the server into local blockbucket.Storage using a 4-worker BatchPool.
type Downloader struct {
	baseURL *url.URL
	token   string
	store   blockbucket.Storage
	client  *resty.Client

	jobPool *util.JobPool
	batcher *util.Batcher[DownloadRequest]

	// For tracking in flight downloads, when downloaded we just use the same thing
	mu       sync.Mutex
	inFlight map[blockbucket.BlobKey]*inflightDownload
}

// NewDownloader creates a Downloader targeting baseURL (e.g. http://host/servers/<id>/objects).
func NewDownloader(baseURL *url.URL, token string, store blockbucket.Storage) *Downloader {
	pgo.AllowLib("resty.dev/v3", "github.com/Unbreathable/serverman-backend/helper/util", "context", "github.com/Liphium/lutil", "sync", "golang.org/x/sync/semaphore")

	copied := *baseURL
	d := &Downloader{
		baseURL:  &copied,
		token:    token,
		store:    store,
		client:   resty.New(),
		inFlight: make(map[blockbucket.BlobKey]*inflightDownload),
	}

	d.jobPool = util.NewJobPool(downloadWorkers)
	d.batcher = util.NewBatcher(downloadBatchWindow, int(blockbucket.MaxBatchKeys), func(ctx context.Context, reqs []DownloadRequest) error {
		return d.jobPool.Do(ctx, func(ctx context.Context) error {
			return d.fetchBatch(ctx, reqs)
		})
	})
	return d
}

// Download enqueues a single blob download and blocks until it is stored or ctx is canceled.
// Concurrent requests for the same key and expected hash are deduplicated.
func (d *Downloader) Download(ctx context.Context, req DownloadRequest) error {
	pgo.AllowLib("context", "golang.org/x/sync/semaphore", "sync", "time", "github.com/Unbreathable/serverman-backend/helper/util")
	pgo.Uses(PermDownload)

	d.mu.Lock()
	if existing, ok := d.inFlight[req.Key]; ok && existing.hash == req.ExpectedHash {
		d.mu.Unlock()
		select {
		case <-existing.done:
			return existing.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	entry := &inflightDownload{hash: req.ExpectedHash, done: make(chan struct{})}
	d.inFlight[req.Key] = entry
	d.mu.Unlock()

	var err error
	if req.Batch {
		err = d.batcher.DoOne(req)
	} else {
		err = d.jobPool.Do(ctx, func(ctx context.Context) error {
			return d.fetchSingle(ctx, req)
		})
	}

	d.mu.Lock()
	if d.inFlight[req.Key] == entry {
		delete(d.inFlight, req.Key)
	}
	entry.err = err
	close(entry.done)
	d.mu.Unlock()

	return err
}

// DownloadAll deduplicates reqs by key+hash and dispatches batched and direct downloads in parallel.
// Only non-nil errors are returned.
func (d *Downloader) DownloadAll(reqs []DownloadRequest) []util.BatchOutput[DownloadRequest] {
	pgo.AllowLib("sync")
	pgo.Uses(PermDownload)

	seen := make(map[string]struct{}, len(reqs))
	batched := make([]DownloadRequest, 0, len(reqs))
	directReqs := make([]DownloadRequest, 0, len(reqs))
	handlers := make([]func(ctx context.Context) error, 0, len(reqs))

	for _, req := range reqs {
		dedupKey := string(req.Key) + "\x00" + req.ExpectedHash
		if _, ok := seen[dedupKey]; ok {
			continue
		}
		seen[dedupKey] = struct{}{}

		if req.Batch {
			batched = append(batched, req)
		} else {
			directReqs = append(directReqs, req)
			handlers = append(handlers, func(ctx context.Context) error {
				return d.fetchSingle(ctx, req)
			})
		}
	}

	var g sync.WaitGroup

	var directOutputs []util.BatchOutput[DownloadRequest]
	if len(handlers) > 0 {
		g.Go(func() {
			errs := d.jobPool.DoAll(context.Background(), handlers)
			for i, err := range errs {
				if err != nil {
					directOutputs = append(directOutputs, util.BatchOutput[DownloadRequest]{
						Inputs: []DownloadRequest{directReqs[i]},
						Error:  err,
					})
				}
			}
		})
	}

	var batchOutputs []util.BatchOutput[DownloadRequest]
	if len(batched) > 0 {
		g.Go(func() {
			batchOutputs = d.batcher.Do(batched)
		})
	}

	g.Wait()

	outputs := make([]util.BatchOutput[DownloadRequest], 0, len(directOutputs)+len(batchOutputs))
	outputs = append(outputs, directOutputs...)
	outputs = append(outputs, batchOutputs...)
	return outputs
}

// Close stops the worker pool and closes the HTTP client.
func (d *Downloader) Close() error {
	pgo.AllowLib("sync", "time", "github.com/Unbreathable/serverman-backend/helper/util", "resty.dev/v3")
	pgo.Uses(PermDownloadClose)

	d.batcher.Close()
	d.jobPool.Close()
	return d.client.Close()
}

func (d *Downloader) fetchSingle(ctx context.Context, req DownloadRequest) error {
	pgo.Allow(blockbucket.PermStorageWrite)
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/blockbucket", "resty.dev/v3", "net/url")

	resp, err := d.client.R().
		SetContext(ctx).
		SetHeader("Server-Token", d.token).
		SetResponseDoNotParse(true).
		Get(d.baseURL.JoinPath(string(req.Key)).String())
	if err != nil {
		return fmt.Errorf("download %s: %w", req.Key, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode() < http.StatusOK || resp.StatusCode() >= http.StatusMultipleChoices {
		return fmt.Errorf("download %s: unexpected status %s", req.Key, resp.Status())
	}
	_, err = d.store.Put(req.Key, blockbucket.NewHashVerifyReader(resp.Body, req.ExpectedHash))
	return err
}

func (d *Downloader) fetchBatch(ctx context.Context, reqs []DownloadRequest) error {
	pgo.Allow(blockbucket.PermStorageWrite, blockbucket.PermStorageDelete)
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/blockbucket", "resty.dev/v3", "net/url")

	keys := make([]blockbucket.BlobKey, len(reqs))
	for i, req := range reqs {
		keys[i] = req.Key
	}

	payload, err := (&blockbucket.BatchGetRequest{Keys: keys}).MarshalMsg(nil)
	if err != nil {
		return fmt.Errorf("marshal batch_get: %w", err)
	}

	resp, err := d.client.R().
		SetContext(ctx).
		SetHeader("Server-Token", d.token).
		SetHeader("Content-Type", "application/msgpack").
		SetBody(payload).
		SetResponseDoNotParse(true).
		Post(d.baseURL.JoinPath("batch_get").String())
	if err != nil {
		return fmt.Errorf("batch_get: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode() < http.StatusOK || resp.StatusCode() >= http.StatusMultipleChoices {
		return fmt.Errorf("batch_get: unexpected status %s", resp.Status())
	}

	results, err := d.store.PutStream(resp.Body)
	if err != nil {
		return err
	}

	byKey := make(map[blockbucket.BlobKey]blockbucket.StreamPutResult, len(results))
	for _, res := range results {
		byKey[res.Key] = res
	}
	var firstErr error
	for _, req := range reqs {
		res, ok := byKey[req.Key]
		if !ok {
			if firstErr == nil {
				firstErr = fmt.Errorf("object %q not found in batch response", req.Key)
			}
		} else if req.ExpectedHash != "" && res.Hash != req.ExpectedHash {
			_ = d.store.Delete(req.Key)
			if firstErr == nil {
				firstErr = fmt.Errorf("hash mismatch for %q: got %s, want %s", req.Key, res.Hash, req.ExpectedHash)
			}
		}
	}
	return firstErr
}
