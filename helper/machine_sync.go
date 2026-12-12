package main

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"

	"github.com/Unbreathable/serverman-backend/blockbucket"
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

	// 1. Filter version history to only leave what's needed (collapse updates to create if > 5, no deletes + updates before delete / create, etc.)
	type versionStats struct {
		keepFrom    uint64
		updateCount int
		latestSeq   uint64
	}

	stats := make(map[string]versionStats)
	for _, v := range d.versions {
		st := stats[v.ObjectId]

		st.latestSeq = v.Seq
		switch v.Operation {
		case blockbucket.OperationCreate, blockbucket.OperationDelete:
			st.keepFrom = v.Seq
			st.updateCount = 0
		case blockbucket.OperationUpdate:
			st.updateCount++
		}

		stats[v.ObjectId] = st
	}

	// Do the actual compaction pass, we write the beginning of the array full of all of the things we want to keep, and then later slice it down to the length of items we wanted.
	n := 0
	for _, v := range d.versions {
		st := stats[v.ObjectId]
		if st.updateCount > 5 {
			if v.Seq != st.latestSeq {
				continue
			}
			v.Operation = blockbucket.OperationCreate
		} else if v.Seq < st.keepFrom {
			continue
		}
		d.versions[n] = v
		n++
	}
	d.versions = d.versions[:n]

	// 2. Download all creates and patches (4 download goroutines in parallel)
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

	cleanOutStorage := func() {
		for _, v := range d.versions {
			if v.Operation == blockbucket.OperationDelete || !v.IsRealFile() {
				continue
			}
			_ = d.storage.Delete(v.BlobKey())
		}
	}

	// Wrap in a function so we can cleanly call cleanOutStorage after an err
	if err := func() error {

		// When the context was cancelled while we were downloading or the err group has an error, go to error
		if err := g.Wait(); err != nil {
			return fmt.Errorf("downloading: %w", err)
		}
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("download state machine exit: %w", err)
		}

		// 2.1 Do updates directly in the storage (future TODO: Run in parallel, but we need to do sorting before, kinda annoying for now)
		for _, v := range d.versions {
			if !v.IsRealFile() {
				continue
			}

			switch v.Operation {
			case blockbucket.OperationCreate:
				// Nothing to do, we already downloaded the blob
			case blockbucket.OperationUpdate:
				// Apply the patch to the blob in storage
				if err := blockbucket.ApplyPatch(d.storage, v.CompleteKey(), v.PatchKey(), v.Hash); err != nil {
					return fmt.Errorf("apply patch: %w", err)
				}
				_ = d.storage.Delete(v.PatchKey())
			case blockbucket.OperationDelete:
				_ = d.storage.Delete(v.CompleteKey())
			default:
				return fmt.Errorf("unexpected operation %d for object %s", v.Operation, v.ObjectId)
			}
		}

		// 3. Commit
		if err := d.vm.Import(d.versions...); err != nil {
			return fmt.Errorf("commit: %w", err)
		}

		return nil
	}(); err != nil {
		cleanOutStorage()
		return StateError, err
	}

	// 4. Load files folder
	filesFolder := filepath.Join(d.serverDir, "files")
	if err := os.RemoveAll(filesFolder); err != nil {
		return StateError, fmt.Errorf("remove files folder: %w", err)
	}
	objects, err := d.vm.GetObjects()
	if err != nil {
		return StateError, fmt.Errorf("get objects: %w", err)
	}
	for _, obj := range objects {
		if !obj.IsRealFile() {
			continue
		}

		path, err := obj.FilePath(filesFolder)
		if err != nil {
			return StateError, fmt.Errorf("get file path for object %s: %w", obj.ObjectId, err)
		}
		if err := writeObjectToDisk(d.storage, obj.BlobKey(), path); err != nil {
			return StateError, fmt.Errorf("get blob %s: %w", obj.BlobKey(), err)
		}
	}

	// 5. Start all the syncers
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

	return store.Put(key, blockbucket.NewHashVerifyReader(resp.Body, expectedHash))
}

func writeObjectToDisk(store blockbucket.Storage, key, destPath string) error {
	r, err := store.Get(key)
	if err != nil {
		return fmt.Errorf("get %q: %w", key, err)
	}
	defer r.Close()

	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return fmt.Errorf("mkdir %q: %w", destPath, err)
	}

	f, err := os.Create(destPath)
	if err != nil {
		return fmt.Errorf("create %q: %w", destPath, err)
	}
	if _, err := io.Copy(f, r); err != nil {
		_ = f.Close()
		return fmt.Errorf("write %q: %w", destPath, err)
	}
	return f.Close()
}
