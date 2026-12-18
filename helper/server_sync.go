package main

import (
	"context"
	"fmt"

	"github.com/Unbreathable/serverman-backend/helper/orchestrate"
)

// stateSync initializes a fresh Orchestrate and runs the initial file sync.
func stateSync(ctx context.Context, d *data, emit func(input)) (ServerState, error) {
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

	orch, err := orchestrate.NewOrchestrate(d.ctx, d.url, d.serverId, d.serverDir, d.token, d.server, func(err error) {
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
