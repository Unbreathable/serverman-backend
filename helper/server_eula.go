package main

import (
	"context"

	"github.com/Liphium/pgo"
)

func stateEula(ctx context.Context, d *data, _ func(input)) (ServerState, error) {
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/helper/orchestrate", "os", "path/filepath")
	if d.orchestrate.IsEULAAccepted() {
		return StateStarting, nil
	}
	return StateEula, nil
}
