package main

import (
	"context"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"

	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/fsnotify/fsnotify"
	"golang.org/x/sync/errgroup"
	"resty.dev/v3"
)

var _ Syncer = &NotificationSyncer{}

type NotificationSyncer struct {
	url       *url.URL
	serverId  string
	serverDir string
	vm        *blockbucket.VersionManager
	watcher   *fsnotify.Watcher
}

func NewNotificationSyncer() (*NotificationSyncer, error) {
	return nil, nil
}

func (e *NotificationSyncer) tempFileName(v blockbucket.Version) string {
	return filepath.Join(e.serverDir, fmt.Sprintf("%d-%s.bytes", v.Seq, v.Hash))
}

func (e *NotificationSyncer) downloadUrl(v blockbucket.Version) string {
	return e.url.JoinPath("servers", e.serverId, "download", v.ObjectId).String()
}

// Start implements [Syncer].
func (e *NotificationSyncer) Start(ctx context.Context, versions []blockbucket.Version) (<-chan error, error) {
	_, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("fsnotify: %w", err)
	}

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(4)

	// Do notify thingy
	errChan := make(chan error, 1)
	go func() {
		// We may want to cancel gctx from in here as well cause if we fail yk
	}()

	client := resty.New()

	for _, v := range versions {
		if v.Operation != blockbucket.OperationCreate || !strings.HasPrefix(v.ObjectId, "files:") {
			continue
		}

		g.Go(func() error {
			return downloadFile(gctx, client, e.downloadUrl(v), e.tempFileName(v), v.Hash)
		})
	}

	if err := g.Wait(); err != nil {
		return nil, err
	}

	return errChan, nil
}
