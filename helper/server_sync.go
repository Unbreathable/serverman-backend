package main

import (
	"context"
	"fmt"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/Unbreathable/serverman-backend/helper/connector"
	"github.com/Unbreathable/serverman-backend/helper/orchestrate"
	"github.com/Unbreathable/serverman-backend/helper/orchestrate/games"
)

// stateSync initializes a fresh Orchestrate and runs the initial file sync.
func stateSync(ctx context.Context, d *data, emit func(input)) (ServerState, error) {
	pgo.Allow(
		connector.PermSendStartHosting,
		connector.PermSendVersionsAll,
		connector.PermSendVersionsSince,
		orchestrate.PermDownload,
		orchestrate.PermServerSync,
		blockbucket.PermStorageClose,
		blockbucket.PermStorageDelete,
		blockbucket.PermStorageRead,
		blockbucket.PermStorageWrite,
		blockbucket.PermVersionsClose,
		blockbucket.PermVersionsRead,
		blockbucket.PermVersionsWrite,
	)
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/helper/connector", "github.com/Unbreathable/serverman-backend/helper/orchestrate", "github.com/Liphium/neoroute/client/sdk/v2", "github.com/Unbreathable/serverman-backend/helper/orchestrate/games")

	if d.orchestrate != nil {
		d.orchestrate.Close()
		d.orchestrate = nil
	}

	// Tell the server we're starting
	if err := d.server.SendStartHosting(); err != nil {
		// We just can't host it cause someone else is doing it probably
		return StateAvailable, nil
	}
	if ctx.Err() != nil {
		return StateSync, ctx.Err()
	}

	orch, err := orchestrate.NewOrchestrate(d.ctx, d.url, d.serverId, d.serverDir, d.rootDir, d.token, d.server, games.Minecraft("26.3"), func(err error) {
		log.Error("orchestrate exited unexpectedly", "err", err)
		emit(input{Event: EventOrchestrateFatalError})
	})
	if err != nil {
		return StateError, fmt.Errorf("init orchestrate: %w", err)
	}
	d.orchestrate = orch

	if err := d.orchestrate.Sync(ctx); err != nil {
		return StateError, err
	}
	if !d.orchestrate.IsEULAAccepted() {
		return StateEula, nil
	}
	return StateStarting, nil
}
