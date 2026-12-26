package orchestrate

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/Unbreathable/serverman-backend/helper/connector"
)

// Sync fetches missing versions from the server, downloads & applies real files into local storage,
// materializes the files/ directory, and starts background syncers.
func (o *Orchestrate) Sync(ctx context.Context) error {
	pgo.Allow(blockbucket.PermStorageDelete, blockbucket.PermStorageRead, blockbucket.PermStorageWrite, blockbucket.PermVersionsRead, blockbucket.PermVersionsWrite, PermDownload, connector.PermSendVersionsAll, connector.PermSendVersionsSince)
	pgo.AllowLib("context", "net", "os", "path/filepath", "sync", "github.com/Unbreathable/serverman-backend/blockbucket", "github.com/fsnotify/fsnotify")
	pgo.Uses(PermServerSync)

	// Drop any unconfirmed pending blobs left over from a previous crash.
	if err := o.storage.DeletePrefix(blockbucket.BlobPrefixPending); err != nil {
		return fmt.Errorf("clear pending: %w", err)
	}

	// 1. Fetch latest version history from the server
	versions, err := o.fetchVersions()
	if err != nil {
		return err
	}

	// 2. Filter version history (collapse > 5 updates to Create, drop superseded deletes/updates)
	versions = compactVersions(versions)

	// 3. Download all creates and patches using the 4-worker Downloader (batching small items)
	reqs := make([]DownloadRequest, 0, len(versions))
	for _, v := range versions {
		if v.Operation == blockbucket.OperationDelete || !v.IsRealFile() {
			continue
		}
		expectedHash := ""
		if v.Operation == blockbucket.OperationCreate {
			expectedHash = v.Hash
		}
		reqs = append(reqs, DownloadRequest{
			Key:          v.BlobKey(),
			ExpectedHash: expectedHash,
			Batch:        v.Size <= downloadLargeThreshold,
		})
	}

	cleanOutStorage := func() {
		for _, v := range versions {
			if v.Operation == blockbucket.OperationDelete || !v.IsRealFile() {
				continue
			}
			_ = o.storage.Delete(v.BlobKey())
		}
	}

	if err := func() error {
		if outputs := o.downloader.DownloadAll(reqs); len(outputs) > 0 {
			return fmt.Errorf("downloading: %w", outputs[0].Error)
		}
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("sync canceled: %w", err)
		}

		// 3.1 Apply updates sequentially in storage
		for _, v := range versions {

			// For virtual files that have been updated / delete / overwritten, we need to just delete them
			if !v.IsRealFile() {
				// There are no errors here for things that are not found
				if err := o.storage.Delete(v.CompleteKey()); err != nil {
					return fmt.Errorf("delete virtual file %s: %w", v.CompleteKey(), err)
				}
				continue
			}

			switch v.Operation {
			case blockbucket.OperationCreate:
				// Already downloaded to CompleteKey
			case blockbucket.OperationUpdate:
				if _, err := blockbucket.ApplyPatch(o.storage, v.CompleteKey(), v.PatchKey(), v.Hash); err != nil {
					return fmt.Errorf("apply patch: %w", err)
				}
				_ = o.storage.Delete(v.PatchKey())
			case blockbucket.OperationDelete:
				_ = o.storage.Delete(v.CompleteKey())
			default:
				return fmt.Errorf("unexpected operation %d for object %s", v.Operation, v.ObjectId)
			}
		}

		// 4. Commit versions
		if err := o.vm.Import(versions...); err != nil {
			return fmt.Errorf("commit: %w", err)
		}
		return nil
	}(); err != nil {
		cleanOutStorage()
		return err
	}

	// 5. Materialize files/ directory
	filesFolder := o.filesDir()
	if err := os.RemoveAll(filesFolder); err != nil {
		return fmt.Errorf("remove files folder: %w", err)
	}
	objects, err := o.vm.GetObjects()
	if err != nil {
		return fmt.Errorf("get objects: %w", err)
	}
	for _, obj := range objects {
		if !obj.IsRealFile() {
			continue
		}
		path, err := obj.FilePath(filesFolder)
		if err != nil {
			return fmt.Errorf("get file path for object %s: %w", obj.ObjectId, err)
		}
		if err := writeObjectToDisk(o.storage, obj.BlobKey(), path); err != nil {
			return fmt.Errorf("write blob %s: %w", obj.BlobKey(), err)
		}
	}

	// 6. Start background syncers
	return o.initSyncers()
}

func (o *Orchestrate) fetchVersions() ([]blockbucket.Version, error) {
	pgo.Allow(connector.PermSendVersionsAll, connector.PermSendVersionsSince, blockbucket.PermVersionsRead)
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/blockbucket", "github.com/Unbreathable/serverman-backend/helper/connector", "github.com/Liphium/neoroute/client/sdk/v2", "time")

	seq, err := o.vm.LatestSeq()
	if err != nil {
		return nil, fmt.Errorf("latest seq: %w", err)
	}
	if seq == 0 {
		res, err := o.conn.SendVersionsAll()
		if err != nil {
			return nil, fmt.Errorf("send versions all: %w", err)
		}
		return res.Versions, nil
	}
	res, err := o.conn.SendVersionsSince(blockbucket.VersionsSinceRequest{
		Since: seq,
	})
	if err != nil {
		return nil, fmt.Errorf("send versions since: %w", err)
	}
	return res.Versions, nil
}

func compactVersions(versions []blockbucket.Version) []blockbucket.Version {
	type versionStats struct {
		keepFrom    uint64
		updateCount int
		latestSeq   uint64
	}

	stats := make(map[blockbucket.ObjectId]versionStats)
	for _, v := range versions {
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

	n := 0
	for _, v := range versions {
		st := stats[v.ObjectId]
		if st.updateCount > 5 {
			if v.Seq != st.latestSeq {
				continue
			}
			v.Operation = blockbucket.OperationCreate
		} else if v.Seq < st.keepFrom {
			continue
		}
		versions[n] = v
		n++
	}
	return versions[:n]
}

func (o *Orchestrate) initSyncers() error {
	pgo.AllowLib("context", "net", "os", "path/filepath", "sync", "github.com/fsnotify/fsnotify")

	o.syncers = []Syncer{
		&NotificationSyncer{
			filesDir: o.filesDir(),
			uploader: o.uploader,
		},
		&ChunkSyncer{
			serverDir:  o.serverDir,
			sockPath:   o.chunkSockPath(),
			vm:         o.vm,
			storage:    o.storage,
			downloader: o.downloader,
			uploader:   o.uploader,
		},
	}
	o.syncCtx, o.syncCancel = context.WithCancel(o.ctx)

	for _, s := range o.syncers {
		if err := s.Start(o.syncCtx, func(err error) {
			o.errorOnce.Do(func() {
				o.syncCancel()
				if o.onError != nil {
					o.onError(err)
				}
			})
		}); err != nil {
			o.syncCancel()
			return fmt.Errorf("start syncer: %w", err)
		}
	}
	return nil
}

func writeObjectToDisk(store blockbucket.Storage, key blockbucket.BlobKey, destPath string) error {
	pgo.Allow(blockbucket.PermStorageRead)
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/blockbucket", "os", "path/filepath", "io")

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
