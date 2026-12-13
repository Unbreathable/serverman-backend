package main

import (
	"context"
	"time"
)

func stateStopping(ctx context.Context, d *data, _ ServerState, i input) (ServerState, error) {
	if err := d.orchestrate.StopServer(); err != nil {
		return StateError, err
	}

	// We wait for fsnotify events to still arrive (so everything the server saved is actually flushed)
	time.Sleep(200 * time.Millisecond)

	if err := d.orchestrate.FlushUploads(ctx); err != nil {
		return StateError, err
	}

	// Tell the server we're done
	d.cleanupSession()
	if err := d.server.SendStopHosting(); err != nil {
		log.Warn("couldn't send the server that we're stopping")
		return StateAvailable, nil
	}

	return StateAvailable, nil
}
