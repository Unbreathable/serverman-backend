package main

import "context"

func stateSync(_ context.Context, d *data, _ ServerState, _ input) (ServerState, error) {
	return StateSync, nil
}
