package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"

	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/zeebo/xxh3"
	"golang.org/x/sync/errgroup"
	"resty.dev/v3"
)

// The url going in is from the server, which may have query parameters, etc.
func downloadBaseUrl(u *url.URL, serverId string) *url.URL {
	base := *u
	switch base.Scheme {
	case "ws":
		base.Scheme = "http"
	case "wss":
		base.Scheme = "https"
	}
	base.Path = ""
	base.RawPath = ""
	base.RawQuery = ""
	return base.JoinPath("servers", serverId, "download")
}

// This is the state where we synchronize and do hash verification, although all of that really happens in the syncers.
func stateSync(ctx context.Context, d *data, _ ServerState, _ input) (ServerState, error) {

	// We create syncers here to catch errors early, we don't want to later cancel the sync cause of a dumb code mistake
	sync1, err := NewNotificationSyncer()
	if err != nil {
		return StateError, fmt.Errorf("NewNotificationSyncer: %w", err)
	}
	d.syncers = []Syncer{sync1}

	// 1. Download all files (4 download goroutines in parallel)
	client := resty.New()
	defer client.Close()
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(4)

	for _, v := range d.versions {
		// Don't download deleted stuff (doesn't exist + only download)
		if v.Operation == blockbucket.OperationDelete || !v.IsRealFile() {
			continue
		}

		g.Go(func() error {
			expectedHash := ""
			if v.Operation == blockbucket.OperationCreate {
				expectedHash = v.Hash
			}
			return downloadToStorage(gctx, client, d.storage, downloadBaseUrl(d.url, d.serverId), v.BlobKey(), expectedHash)
		})
	}

	// TODO: Now start applying patches from the updates

	// When the context was cancelled while we were downloading or the err group has an error, go to error
	if err := g.Wait(); err != nil {
		return StateError, err
	}
	if err := ctx.Err(); err != nil {
		return StateError, err
	}

	cleanOutStorage := func() {
		for _, v := range d.versions {
			if v.Operation == blockbucket.OperationDelete || !v.IsRealFile() {
				continue
			}
			_ = d.storage.Delete(v.BlobKey())
		}
	}

	// 2. Commit
	if err := d.vm.Import(d.versions...); err != nil {
		cleanOutStorage()
		return StateError, fmt.Errorf("commit: %w", err)
	}

	// 3. Load files folder
	filesFolder := filepath.Join(d.serverDir, "files")
	if err := os.RemoveAll(filesFolder); err != nil {
		cleanOutStorage()
		return StateError, fmt.Errorf("remove files folder: %w", err)
	}
	objects, err := d.vm.GetObjects()
	if err != nil {
		cleanOutStorage()
		return StateError, fmt.Errorf("get objects: %w", err)
	}
	for _, obj := range objects {
		obj.FilePath(filesFolder)
		obj.BlobKey()
	}

	// 4. Start all the syncers
	d.syncCtx, d.syncCancel = context.WithCancel(d.ctx)
	d.syncErr = make(chan error, len(d.syncers))

	for _, s := range d.syncers {
		errCh, err := s.Start(d.syncCtx, d.versions)
		if err != nil {
			d.syncCancel()
			return StateError, fmt.Errorf("start syncer: %w", err)
		}

		if errCh != nil {
			go func(ch <-chan error) {
				if err := <-ch; err != nil {
					select {
					case d.syncErr <- err:
					default:
					}
				}
			}(errCh)
		}
	}

	return StateStarting, nil
}

type hashVerifyReader struct {
	r        io.Reader
	hasher   *xxh3.Hasher
	expected string
}

func (h *hashVerifyReader) Read(p []byte) (int, error) {
	n, err := h.r.Read(p)
	if n > 0 {
		_, _ = h.hasher.Write(p[:n])
	}
	if err == io.EOF && h.expected != "" {
		sum := h.hasher.Sum128().Bytes()
		if got := hex.EncodeToString(sum[:]); got != h.expected {
			return n, fmt.Errorf("hash mismatch: got %s, want %s", got, h.expected)
		}
	}
	return n, err
}

func downloadToStorage(ctx context.Context, httpClient *resty.Client, store blockbucket.Storage, url *url.URL, key, expectedHash string) error {
	downloadUrl := url.JoinPath(key).String()
	resp, err := httpClient.R().
		SetContext(ctx).
		SetResponseDoNotParse(true).
		Get(downloadUrl)
	if err != nil {
		return fmt.Errorf("download %s: %w", downloadUrl, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode() < 200 || resp.StatusCode() >= 300 {
		return fmt.Errorf("download %s: unexpected status %s", downloadUrl, resp.Status())
	}

	return store.Put(key, &hashVerifyReader{
		r:        resp.Body,
		hasher:   xxh3.New(),
		expected: expectedHash,
	})
}
