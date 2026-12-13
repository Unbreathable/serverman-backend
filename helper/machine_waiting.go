package main

import (
	"context"
)

// This state checks the current connection and fetches the latest version history.
func stateWaiting(_ context.Context, _ *data, _ ServerState, i input) (ServerState, error) {
	if i.Action == ActionStop {
		return StateError, ErrUserInterrupt
	}

	log.Info("waiting for the bastard to start")
	return StateWaiting, nil
}
