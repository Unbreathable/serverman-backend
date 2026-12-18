package main

import "context"

func stateEula(ctx context.Context, d *data, _ func(input)) (ServerState, error) {
	if d.orchestrate.IsEULAAccepted() {
		return StateStarting, nil
	}
	return StateEula, nil
}
