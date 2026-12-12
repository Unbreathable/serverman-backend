package main

import (
	"context"
	"fmt"
	"net/url"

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

func NewNotificationSyncer() (*NotificationSyncer, error) {
	return nil, nil
}

// Start implements [Syncer].
func (e *NotificationSyncer) Start(ctx context.Context, versions []blockbucket.Version) (<-chan error, error) {
	_, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("fsnotify: %w", err)
	}

	// TODO: Actually implement

	// Do notify thingy
	errChan := make(chan error, 1)
	go func() {
		// We may want to cancel gctx from in here as well cause if we fail yk
	}()

	return errChan, nil
}
