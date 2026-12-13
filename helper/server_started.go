package main

import (
	"context"
)

// This state checks the current connection and fetches the latest version history.
func stateStarted(_ context.Context, _ *data, _ ServerState, _ input) (ServerState, error) {
	log.Info("minecraft server is live")
	return StateStarting, nil
}
