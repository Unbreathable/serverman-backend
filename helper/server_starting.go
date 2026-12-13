package main

import (
	"context"
)

// This state checks the current connection and fetches the latest version history.
func stateStarting(_ context.Context, _ *data, _ ServerState, _ input) (ServerState, error) {
	log.Info("WE MADE IT TILL STARTING")
	return StateStarting, nil
}
