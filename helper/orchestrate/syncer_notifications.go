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

	"github.com/Liphium/pgo"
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
	syncWg   sync.WaitGroup
	rules    []WatchRule
	ignores  []string

	fileRules    map[string]struct{}
	patternRules []string
	dirRules     []string

	onError func(error)
	mu      sync.Mutex
	timers  map[string]*time.Timer
	retries map[string]int
}

// Start implements [Syncer].
func (n *NotificationSyncer) Start(ctx context.Context, onError func(error)) error {
	pgo.AllowLib("os", "github.com/fsnotify/fsnotify", "context", "sync", "path/filepath")

	n.onError = onError

	n.fileRules = make(map[string]struct{})
	n.patternRules = nil
	n.dirRules = nil
	for _, rule := range n.rules {
		p := filepath.ToSlash(filepath.Clean(rule.Path))
		if rule.Recursive {
			n.dirRules = append(n.dirRules, p)
		} else if strings.ContainsAny(p, "*?[") {
			n.patternRules = append(n.patternRules, p)
		} else {
			n.fileRules[p] = struct{}{}
		}
	}

	if err := os.MkdirAll(n.filesDir, 0o755); err != nil {
		return fmt.Errorf("mkdir filesDir: %w", err)
	}

	var err error
	n.watcher, err = fsnotify.NewBufferedWatcher(4096)
	if err != nil {
		return fmt.Errorf("fsnotify: %w", err)
	}

	n.timers = make(map[string]*time.Timer)
	n.retries = make(map[string]int)

	watchCtx, cancel := context.WithCancel(ctx)
	n.syncWg.Add(1)
	defer n.syncWg.Done()

	go func() {
		defer n.stopAllTimers()
		defer n.watcher.Close()
		defer func() {
			// Keep draining watcher events until all in-flight watchTree calls finish.
			// On Windows, fsnotify's single internal goroutine handles both Events and Add(),
			// so closing or stopping reads while Add() is in flight can deadlock it.
			done := make(chan struct{})
			go func() {
				n.syncWg.Wait()
				close(done)
			}()
			for {
				select {
				case <-done:
					return
				case _, ok := <-n.watcher.Events:
					if !ok {
						<-done
						return
					}
				case _, ok := <-n.watcher.Errors:
					if !ok {
						<-done
						return
					}
				}
			}
		}()
		defer cancel()

		for {
			select {
			case err, ok := <-n.watcher.Errors:
				if !ok {
					return
				}
				onError(err)
				return

			case <-watchCtx.Done():
				return

			case event, ok := <-n.watcher.Events:
				if !ok {
					return
				}
				n.handleEvent(watchCtx, event)
			}
		}
	}()

	// Start watching here to make sure we don't pile up on events for the Windows backend of fsnotify
	if err := n.watchTree(n.filesDir); err != nil {
		cancel()
		return fmt.Errorf("watch tree: %w", err)
	}
	return nil
}

func (n *NotificationSyncer) handleEvent(ctx context.Context, event fsnotify.Event) {
	pgo.AllowLib("github.com/fsnotify/fsnotify", "os", "sync", "path/filepath", "time")

	if event.Has(fsnotify.Create) {
		if info, err := os.Stat(event.Name); err == nil && info.IsDir() {

			// We need to offload this to a different goroutine to make sure we don't block the watcher (Windows backend issues)
			dir := event.Name
			n.syncWg.Go(func() {
				if err := n.watchTree(dir); err != nil {
					log.Warn("watch new dir failed", "dir", dir, "err", err)
				}
				// Schedule any files created inside the new dir before the watch was attached.
				_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
					if err == nil && !d.IsDir() {
						n.schedule(ctx, p, syncDebounceWindow)
					}
					return nil
				})
			})
			return
		}
	}

	if event.Has(fsnotify.Create) || event.Has(fsnotify.Write) || event.Has(fsnotify.Remove) || event.Has(fsnotify.Rename) {
		n.schedule(ctx, event.Name, syncDebounceWindow)
	}
}

func (n *NotificationSyncer) schedule(ctx context.Context, path string, delay time.Duration) {
	pgo.AllowLib("path/filepath", "sync", "time")

	rel, err := filepath.Rel(n.filesDir, path)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") || !n.shouldSync(rel) {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if ctx.Err() != nil {
		return
	}
	if old, ok := n.timers[path]; ok {
		old.Stop()
	}

	var timer *time.Timer
	timer = time.AfterFunc(delay, func() {
		if err := n.syncPath(path, rel); err != nil && ctx.Err() == nil {
			n.mu.Lock()

			n.retries[path]++
			if n.retries[path] > syncMaxUploadRetries {
				n.mu.Unlock()
				n.onError(fmt.Errorf("too many retries while synchronizing: %w", err))
				return
			}

			backoff := min(time.Duration(n.retries[path])*2*time.Second, syncMaxBackoff)
			n.mu.Unlock()

			log.Warn("file sync failed, retrying", "path", rel, "backoff", backoff, "err", err)
			n.schedule(ctx, path, backoff)
			return
		}

		n.mu.Lock()
		delete(n.retries, path)
		if n.timers[path] == timer {
			delete(n.timers, path)
		}
		n.mu.Unlock()
	})
	n.timers[path] = timer
}

func (n *NotificationSyncer) syncPath(fullPath, relPath string) error {
	pgo.Allow(PermUpload, PermUploadDelete)
	pgo.AllowLib("context", "os", "sync", "github.com/Unbreathable/serverman-backend/blockbucket", "github.com/Unbreathable/serverman-backend/helper/util", "golang.org/x/sync/semaphore")

	objectId := blockbucket.FileObjectId(relPath)

	info, err := os.Stat(fullPath)
	if err != nil {
		if os.IsNotExist(err) {
			return n.uploader.Delete(objectId)
		}
		return err
	}
	if info.IsDir() {
		return nil
	}

	return n.uploader.UploadFile(objectId, fullPath)
}

func (n *NotificationSyncer) stopAllTimers() {
	pgo.AllowLib("sync", "time")

	n.mu.Lock()
	defer n.mu.Unlock()
	for path, t := range n.timers {
		t.Stop()
		delete(n.timers, path)
	}
}

// Flush implements [Syncer]. It stops all pending debounce timers, flushes any in-flight
// batched uploads, and immediately uploads/deletes the pending paths via UploadFilesImmediate.
func (n *NotificationSyncer) Flush(ctx context.Context) error {
	pgo.Allow(PermUploadFlush, PermUpload)
	pgo.AllowLib("path/filepath", "sync", "time", "github.com/Unbreathable/serverman-backend/blockbucket", "github.com/Unbreathable/serverman-backend/helper/util")

	n.syncWg.Wait()

	n.mu.Lock()
	files := make([]FileUpload, 0, len(n.timers))
	for path, t := range n.timers {
		t.Stop()
		delete(n.timers, path)
		rel, err := filepath.Rel(n.filesDir, path)
		if err != nil {
			continue
		}
		files = append(files, FileUpload{
			ObjectId: blockbucket.FileObjectId(rel),
			FilePath: path,
		})
	}
	n.mu.Unlock()

	if n.uploader != nil {
		n.uploader.Flush(ctx)
	}

	if len(files) == 0 {
		return nil
	}
	for _, out := range n.uploader.UploadFilesImmediate(files) {
		if out.Error != nil {
			return out.Error
		}
	}
	return nil
}

// watchTree recursively adds root and all of its subdirectories to e.watcher.
func (n *NotificationSyncer) watchTree(root string) error {
	pgo.AllowLib("path/filepath")

	return filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			return nil
		}
		if rel, relErr := filepath.Rel(n.filesDir, path); relErr == nil && rel != "." && matchesPaths(rel, n.ignores) {
			return filepath.SkipDir
		}
		if err := n.watcher.Add(path); err != nil {
			return fmt.Errorf("watch %q: %w", path, err)
		}
		return nil
	})
}

// shouldSync reports whether relPath (relative to filesDir) matches a configured WatchRule and is not excluded by globalIgnores or the rule's Ignore list.
func (n *NotificationSyncer) shouldSync(relPath string) bool {
	pgo.AllowLib("path/filepath")

	rel := filepath.ToSlash(filepath.Clean(relPath))
	if matchesPaths(rel, n.ignores) {
		return false
	}

	if _, ok := n.fileRules[rel]; ok {
		return true
	}
	for _, p := range n.patternRules {
		if ok, _ := filepath.Match(p, rel); ok {
			return true
		}
	}
	for _, dir := range n.dirRules {
		if rel == dir || strings.HasPrefix(rel, dir+"/") {
			return true
		}
	}

	return false
}

func matchesPaths(relPath string, patterns []string) bool {
	pgo.AllowLib("path/filepath")

	rel := filepath.ToSlash(filepath.Clean(relPath))
	base := filepath.Base(rel)
	for _, p := range patterns {
		clean := filepath.ToSlash(filepath.Clean(p))
		if rel == clean || base == clean || strings.HasPrefix(rel, clean+"/") {
			return true
		}
		if ok, _ := filepath.Match(clean, rel); ok {
			return true
		}
		if ok, _ := filepath.Match(clean, base); ok {
			return true
		}
	}
	return false
}
