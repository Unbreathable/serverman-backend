package orchestrate

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/fsnotify/fsnotify"
)

const (
	syncDebounceWindow = 500 * time.Millisecond
	syncMaxBackoff     = 15 * time.Second
)

var _ Syncer = &NotificationSyncer{}

type NotificationSyncer struct {
	filesDir string
	uploader *Uploader
	watcher  *fsnotify.Watcher

	mu      sync.Mutex
	timers  map[string]*time.Timer
	retries map[string]int
}

// Start implements [Syncer].
func (e *NotificationSyncer) Start(ctx context.Context) (<-chan error, error) {
	if err := os.MkdirAll(e.filesDir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir filesDir: %w", err)
	}

	var err error
	e.watcher, err = fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("fsnotify: %w", err)
	}
	if err := e.watchTree(e.filesDir); err != nil {
		_ = e.watcher.Close()
		return nil, fmt.Errorf("watch tree: %w", err)
	}

	e.timers = make(map[string]*time.Timer)
	e.retries = make(map[string]int)

	errChan := make(chan error, 1)
	go func() {
		defer close(errChan)
		defer e.stopAllTimers()
		defer e.watcher.Close()

		for {
			select {
			case err, ok := <-e.watcher.Errors:
				if !ok {
					return
				}
				select {
				case errChan <- err:
				default:
				}
				return

			case <-ctx.Done():
				return

			case event, ok := <-e.watcher.Events:
				if !ok {
					return
				}
				e.handleEvent(ctx, event)
			}
		}
	}()

	return errChan, nil
}

func (e *NotificationSyncer) handleEvent(ctx context.Context, event fsnotify.Event) {
	if event.Has(fsnotify.Create) {
		if info, err := os.Stat(event.Name); err == nil && info.IsDir() {
			if err := e.watchTree(event.Name); err != nil {
				log.Warn("watch new dir failed", "dir", event.Name, "err", err)
			}
			// Schedule any files created inside the new dir before the watch was attached.
			_ = filepath.WalkDir(event.Name, func(p string, d fs.DirEntry, err error) error {
				if err == nil && !d.IsDir() {
					e.schedule(ctx, p, syncDebounceWindow)
				}
				return nil
			})
			return
		}
	}

	if event.Has(fsnotify.Create) || event.Has(fsnotify.Write) || event.Has(fsnotify.Remove) || event.Has(fsnotify.Rename) {
		e.schedule(ctx, event.Name, syncDebounceWindow)
	}
}

func (e *NotificationSyncer) schedule(ctx context.Context, path string, delay time.Duration) {
	rel, err := filepath.Rel(e.filesDir, path)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") || shouldIgnoreFile(rel) {
		return
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if ctx.Err() != nil {
		return
	}
	if old, ok := e.timers[path]; ok {
		old.Stop()
	}

	var timer *time.Timer
	timer = time.AfterFunc(delay, func() {
		if err := e.syncPath(ctx, path, rel); err != nil && ctx.Err() == nil {
			e.mu.Lock()
			e.retries[path]++
			backoff := min(time.Duration(e.retries[path])*2*time.Second, syncMaxBackoff)
			e.mu.Unlock()

			log.Warn("file sync failed, retrying", "path", rel, "backoff", backoff, "err", err)
			e.schedule(ctx, path, backoff)
			return
		}

		e.mu.Lock()
		delete(e.retries, path)
		if e.timers[path] == timer {
			delete(e.timers, path)
		}
		e.mu.Unlock()
	})
	e.timers[path] = timer
}

func (e *NotificationSyncer) syncPath(ctx context.Context, fullPath, relPath string) error {
	objectId := blockbucket.FileObjectId(relPath)

	info, err := os.Stat(fullPath)
	if err != nil {
		if os.IsNotExist(err) {
			return e.uploader.Delete(objectId)
		}
		return err
	}
	if info.IsDir() {
		return nil
	}

	return e.uploader.UploadFile(objectId, fullPath)
}

func (e *NotificationSyncer) stopAllTimers() {
	e.mu.Lock()
	defer e.mu.Unlock()
	for path, t := range e.timers {
		t.Stop()
		delete(e.timers, path)
	}
}

// Flush implements [Syncer]. It cancels all pending debounce timers and immediately
// uploads/deletes their paths via UploadFiles (bypassing the 1-minute batch window).
func (e *NotificationSyncer) Flush(ctx context.Context) error {
	e.mu.Lock()
	files := make([]FileUpload, 0, len(e.timers))
	for path, t := range e.timers {
		t.Stop()
		delete(e.timers, path)
		rel, err := filepath.Rel(e.filesDir, path)
		if err != nil {
			continue
		}
		files = append(files, FileUpload{
			ObjectId: blockbucket.FileObjectId(rel),
			FilePath: path,
		})
	}
	e.mu.Unlock()

	if len(files) == 0 {
		return nil
	}
	for _, out := range e.uploader.UploadFiles(files) {
		if out.Error != nil {
			return out.Error
		}
	}
	return nil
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

func shouldIgnoreFile(relPath string) bool {
	slash := filepath.ToSlash(relPath)
	base := filepath.Base(slash)
	if base == "session.lock" || strings.HasSuffix(base, ".tmp") {
		return true
	}
	if (strings.HasSuffix(base, ".mca") || strings.HasSuffix(base, ".mcc")) && filepath.Base(filepath.Dir(slash)) == "region" {
		return true
	}
	if slash == "logs" || strings.HasPrefix(slash, "logs/") {
		return true
	}
	return false
}
