package main

import (
	"context"
	"path/filepath"
)

// This state starts the server and pulls any java version or other shit we might need.
func stateStarting(ctx context.Context, d *data, _ ServerState, _ input) (ServerState, error) {

	// Try setting up everything to get the server ready
	if err := d.orchestrate.SetupServer(ctx, filepath.Join(d.rootDir, "runtimes")); err != nil {
		return StateError, err
	}

	// Start the server or go to EULA
	if !d.orchestrate.IsEULAAccepted() {
		return StateEula, nil
	}
	if err := d.orchestrate.StartServer(ctx, func(err error) {
		if d.machine.Current() == StateStarted {
			log.Warn("minecraft server exited unexpectedly", "err", err)
			_, _ = d.machine.SetAndCancel(d.ctx, StateStopping, input{})
		}
	}); err != nil {
		log.Error("couldn't start server", "err", err)
		return StateStopping, nil
	}

	// Make sure everyone can connect
	if err := d.server.SendServerReady(); err != nil {
		log.Error("couldn't send server ready", "err", err)
		return StateStopping, nil
	}

	return StateStarted, nil
}
