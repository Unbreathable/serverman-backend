package orchestrate

import (
	"context"

	"github.com/Unbreathable/serverman-backend/blockbucket"
)

var _ Syncer = &ChunkSyncer{}

type ChunkSyncer struct {
	vm      *blockbucket.VersionManager
	watcher *blockbucket.BadgerStorage
}

// Start implements [Syncer].
func (e *ChunkSyncer) Start(ctx context.Context) (<-chan error, error) {

	return nil, nil
}
