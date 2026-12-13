package main

import (
	"context"
)

// This state is invoked when the server is available, meaning we can only host
func stateAvailable(_ context.Context, d *data, _ ServerState, i input) (ServerState, error) {
	d.cleanupSession()

	switch i.Action {
	case ActionHost:

		// Tell the server we're starting
		if err := d.server.SendStartHosting(); err != nil {
			// We just can't host it cause someone else is doing it probably
			return StateAvailable, nil
		}

		return StateSync, nil
	case ActionStop:
		return StateError, ErrUserInterrupt
	}

	// We just stay if the user doesn't wanna join
	return StateAvailable, nil
}
