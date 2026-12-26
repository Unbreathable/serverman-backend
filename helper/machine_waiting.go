package main

import (
	"context"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/helper/connector"
)

// This state checks the current connection and fetches the latest version history.
func stateWaiting(_ context.Context, d *data, _ ServerState, i input) (ServerState, error) {
	pgo.Allow(connector.PermSendBridgeAbort)
	pgo.AllowLib("log/slog")
	d.cleanupSession()

	if i.Action == ActionStop {
		return StateError, ErrUserInterrupt
	}

	log.Info("waiting for the bastard to start")
	return StateWaiting, nil
}
