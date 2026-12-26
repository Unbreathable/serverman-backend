package main

import (
	"context"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/helper/connector"
	"github.com/Unbreathable/serverman-backend/helper/orchestrate"
)

// This state starts the server and pulls any java version or other shit we might need.
func stateStarting(ctx context.Context, d *data, emit func(input)) (ServerState, error) {
	pgo.Allow(
		connector.PermSendServerReady,
		connector.PermOnBridgeAborted,
		connector.PermOnBridgePacket,
		orchestrate.PermServerSetup,
		orchestrate.PermEULAAccept,
		orchestrate.PermServerStart,
	)
	pgo.AllowLib("archive/tar", "compress/gzip", "io", "log/slog", "net/url", "os", "path/filepath", "resty.dev/v3", "sync", "github.com/Unbreathable/serverman-backend/helper/connector", "github.com/Unbreathable/serverman-backend/helper/orchestrate", "github.com/Liphium/neoroute/client/sdk/v2")

	// Try setting up everything to get the server ready
	if err := d.orchestrate.SetupServer(ctx); err != nil {
		log.Error("couldn't setup server", "err", err)
		return StateError, err
	}

	// Start the server and accept EULA
	if err := d.orchestrate.AcceptEULA(); err != nil {
		log.Error("couldn't accept EULA", "err", err)
		return StateError, err
	}
	if err := d.orchestrate.StartServer(ctx, func(err error) {
		emit(input{Event: EventServerExited})
	}); err != nil {
		log.Error("couldn't start server", "err", err)
		return StateStopping, nil
	}
	d.port = d.orchestrate.Port()
	d.orchestrate.StartBridge()

	// Make sure everyone can connect
	if err := d.server.SendServerReady(); err != nil {
		log.Error("couldn't send server ready", "err", err)
		return StateStopping, nil
	}

	return StateStarted, nil
}
