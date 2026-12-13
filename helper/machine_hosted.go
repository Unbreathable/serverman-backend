package main

import "context"

// This state is invoked when the server is hosted, meaning we can only join
func stateHosted(_ context.Context, d *data, _ ServerState, i input) (ServerState, error) {
	d.cleanupSession()

	// There isn't really anything that can go wrong with building the bridge, since we are already connected to the server
	if i.Action == ActionJoin {
		return StateBridging, nil
	}

	// We just stay if the user doesn't wanna join
	return StateHosted, nil
}
