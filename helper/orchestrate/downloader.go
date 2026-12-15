package orchestrate

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/Unbreathable/serverman-backend/helper/util"
	"resty.dev/v3"
)

const (
	downloadWorkers        = 4
	downloadBatchWindow    = 50 * time.Millisecond
	downloadLargeThreshold = 256 << 10 // 256 KiB
)

// DownloadRequest describes a single blob to fetch into local storage.
type DownloadRequest struct {
	Key          blockbucket.BlobKey // blob key (e.g. v.BlobKey())
	ExpectedHash string              // optional xxh3-128 hex hash; verified if non-empty
	Large        bool                // true => direct GET /*, false => coalesce into batch_get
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
	pool    *util.BatchPool[DownloadRequest]

	mu       sync.Mutex
	inFlight map[blockbucket.BlobKey]*inflightDownload
}

// NewDownloader creates a Downloader targeting baseURL (e.g. http://host/servers/<id>/objects).
func NewDownloader(baseURL *url.URL, token string, store blockbucket.Storage) *Downloader {
	copied := *baseURL
	d := &Downloader{
		baseURL:  &copied,
		token:    token,
		store:    store,
		client:   resty.New(),
		inFlight: make(map[blockbucket.BlobKey]*inflightDownload),
	}
	d.pool = util.NewBatchPool(util.BatchPoolConfig[DownloadRequest]{
		Workers:     downloadWorkers,
		MaxBatch:    blockbucket.MaxBatchKeys,
		BatchWindow: downloadBatchWindow,
		RunSingle:   d.fetchSingle,
		RunBatch:    d.fetchBatch,
	})
	return d
}

// Download enqueues a single blob download and blocks until it is stored or ctx is canceled.
// Concurrent requests for the same key and expected hash are deduplicated.
func (d *Downloader) Download(ctx context.Context, req DownloadRequest) error {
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

	err := d.pool.Submit(ctx, req, req.Large)

	d.mu.Lock()
	if d.inFlight[req.Key] == entry {
		delete(d.inFlight, req.Key)
	}
	entry.err = err
	close(entry.done)
	d.mu.Unlock()

	return err
}

// DownloadAll deduplicates reqs by key+hash and dispatches them immediately to the pool.
func (d *Downloader) DownloadAll(ctx context.Context, reqs []DownloadRequest) error {
	seen := make(map[string]struct{}, len(reqs))
	unique := make([]DownloadRequest, 0, len(reqs))
	for _, req := range reqs {
		dedupKey := string(req.Key) + "\x00" + req.ExpectedHash
		if _, ok := seen[dedupKey]; ok {
			continue
		}
		seen[dedupKey] = struct{}{}
		unique = append(unique, req)
	}
	return d.pool.SubmitAll(ctx, unique, func(r DownloadRequest) bool { return r.Large })
}

// Close stops the worker pool and closes the HTTP client.
func (d *Downloader) Close() error {
	d.pool.Close()
	return d.client.Close()
}

func (d *Downloader) fetchSingle(ctx context.Context, req DownloadRequest) error {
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

func (d *Downloader) fetchBatch(ctx context.Context, reqs []DownloadRequest) []error {
	errs := make([]error, len(reqs))
	keys := make([]blockbucket.BlobKey, len(reqs))
	for i, req := range reqs {
		keys[i] = req.Key
	}

	payload, err := (&blockbucket.BatchGetRequest{Keys: keys}).MarshalMsg(nil)
	if err != nil {
		fillErrors(errs, fmt.Errorf("marshal batch_get: %w", err))
		return errs
	}

	resp, err := d.client.R().
		SetContext(ctx).
		SetHeader("Server-Token", d.token).
		SetHeader("Content-Type", "application/msgpack").
		SetBody(payload).
		SetResponseDoNotParse(true).
		Post(d.baseURL.JoinPath("batch_get").String())
	if err != nil {
		fillErrors(errs, fmt.Errorf("batch_get: %w", err))
		return errs
	}
	defer resp.Body.Close()

	if resp.StatusCode() < http.StatusOK || resp.StatusCode() >= http.StatusMultipleChoices {
		fillErrors(errs, fmt.Errorf("batch_get: unexpected status %s", resp.Status()))
		return errs
	}

	results, err := d.store.PutStream(resp.Body)
	if err != nil {
		fillErrors(errs, err)
		return errs
	}

	byKey := make(map[blockbucket.BlobKey]blockbucket.StreamPutResult, len(results))
	for _, res := range results {
		byKey[res.Key] = res
	}
	for i, req := range reqs {
		res, ok := byKey[req.Key]
		if !ok {
			errs[i] = fmt.Errorf("object %q not found in batch response", req.Key)
		} else if req.ExpectedHash != "" && res.Hash != req.ExpectedHash {
			_ = d.store.Delete(req.Key)
			errs[i] = fmt.Errorf("hash mismatch for %q: got %s, want %s", req.Key, res.Hash, req.ExpectedHash)
		}
	}
	return errs
}

func fillErrors(errs []error, err error) {
	for i := range errs {
		errs[i] = err
	}
}
