package main

import (
	"context"
	"fmt"

	"github.com/Unbreathable/serverman-backend/helper/orchestrate"
)

// stateSync initializes a fresh Orchestrate and runs the initial file sync.
func stateSync(ctx context.Context, d *data, _ ServerState, _ input) (ServerState, error) {
	if d.orchestrate != nil {
		d.orchestrate.Close()
		d.orchestrate = nil
	}

	orch, err := orchestrate.NewOrchestrate(d.ctx, d.url, d.serverId, d.serverDir, d.token, d.server)
	if err != nil {
		return StateError, fmt.Errorf("init orchestrate: %w", err)
	}
	d.orchestrate = orch

	if err := d.orchestrate.Sync(ctx); err != nil {
		return StateError, err
	}

	return StateStarting, nil
}
