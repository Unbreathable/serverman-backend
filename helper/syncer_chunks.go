package main

import (
	"context"
	"fmt"

	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/fsnotify/fsnotify"
)

var _ Syncer = &ChunkSyncer{}

type ChunkSyncer struct {
	vm      *blockbucket.VersionManager
	watcher *blockbucket.BadgerStorage
}

func NewChunkSyncer() (*ChunkSyncer, error) {
	return nil, nil
}

// Start implements [Syncer].
func (e *ChunkSyncer) Start(ctx context.Context, versions []blockbucket.Version) (<-chan error, error) {
	_, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("fsnotify: %w", err)
	}

	go func() {

	}()

	return nil, nil
}
