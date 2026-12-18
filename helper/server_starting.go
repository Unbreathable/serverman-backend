package main

import (
	"context"
	"path/filepath"
)

// This state starts the server and pulls any java version or other shit we might need.
func stateStarting(ctx context.Context, d *data, emit func(input)) (ServerState, error) {

	// Try setting up everything to get the server ready
	if err := d.orchestrate.SetupServer(ctx, filepath.Join(d.rootDir, "runtimes")); err != nil {
		log.Error("couldn't setup server", "err", err)
		return StateError, err
	}

	// Start the server and accept EULA
	if err := d.orchestrate.AcceptEULA(); err != nil {
		log.Error("couldn't accept EULA", "err", err)
		return StateError, err
	}
	if err := d.orchestrate.StartServer(ctx, func(err error) {
		log.Warn("minecraft server exited unexpectedly", "err", err)
		emit(input{Event: EventServerExited})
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
