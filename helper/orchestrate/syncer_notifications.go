package orchestrate

import (
	"context"
	"fmt"
	"io/fs"
	"net/url"
	"path/filepath"

	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/fsnotify/fsnotify"
)

var _ Syncer = &NotificationSyncer{}

type NotificationSyncer struct {
	url       *url.URL
	serverId  string
	serverDir string
	vm        *blockbucket.VersionManager
	watcher   *fsnotify.Watcher
}

// Start implements [Syncer].
func (e *NotificationSyncer) Start(ctx context.Context) (<-chan error, error) {
	var err error
	e.watcher, err = fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("fsnotify: %w", err)
	}
	if err := e.watchTree(e.serverDir); err != nil {
		_ = e.watcher.Close()
		return nil, fmt.Errorf("watch tree: %w", err)
	}

	errChan := make(chan error, 1)
	go func() {
		defer close(errChan)
		defer e.watcher.Close()

		for {
			select {
			// When there is an internal error, go out and return it to the caller
			case err, ok := <-e.watcher.Errors:
				if !ok {
					return
				}

				// Do not block on the error channel
				select {
				case errChan <- err:
				default:
				}
				return

			// When we are closed, just close the watcher and exit
			case <-ctx.Done():
				e.watcher.Close()
				return

			case event := <-e.watcher.Events:
				switch {
				case event.Has(fsnotify.Create):
				}
			}
		}
	}()

	return errChan, nil
}

// watchTree recursively adds root and all of its subdirectories to e.watcher.
func (e *NotificationSyncer) watchTree(root string) error {
	return filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			return nil
		}
		if err := e.watcher.Add(path); err != nil {
			return fmt.Errorf("watch %q: %w", path, err)
		}
		return nil
	})
}
