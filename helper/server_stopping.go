package main

import (
	"context"
	"time"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/Unbreathable/serverman-backend/helper/connector"
	"github.com/Unbreathable/serverman-backend/helper/orchestrate"
)

func stateStopping(ctx context.Context, d *data, _ func(input)) (ServerState, error) {
	pgo.Allow(
		connector.PermSendStopHosting,
		connector.PermSendBridgeAbort,
		orchestrate.PermServerStop,
		orchestrate.PermUploadFlush,
		orchestrate.PermUpload,
		blockbucket.PermStorageWrite,
		blockbucket.PermVersionsRead,
	)
	pgo.AllowLib("log/slog", "time", "github.com/Unbreathable/serverman-backend/helper/connector", "github.com/Unbreathable/serverman-backend/helper/orchestrate", "github.com/Liphium/neoroute/client/sdk/v2")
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
		return StateExiting, nil
	}

	return StateExiting, nil
}
