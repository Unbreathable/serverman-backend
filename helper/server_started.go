package main

import (
	"context"
)

// This state checks the current connection and fetches the latest version history.
func stateStarted(_ context.Context, _ *data, _ ServerState, i input) (ServerState, error) {
	switch i.Action {
	case ActionStop:
		return StateStopping, nil
	}

	return StateStarted, nil
}
