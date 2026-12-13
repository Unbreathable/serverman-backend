package main

import (
	"context"
	"fmt"

	client "github.com/Liphium/neoroute/client/sdk/v2"
	"github.com/Unbreathable/serverman-backend/helper/connector"
)

// stateChecking connects to the filestream WebSocket server.
func stateChecking(_ context.Context, d *data, _ ServerState, _ input) (ServerState, error) {
	srv := connector.NewFileStreamConnector(client.Config{
		ErrorHandler: func(err error) {
			log.Error("sending went wrong", "err", err)
		},
	})

	// Build the connection URL to the Neoroute server
	u := d.url.JoinPath("servers", "filestream")
	q := u.Query()
	q.Set("id", d.serverId)
	u.RawQuery = q.Encode()

	// Try the connection to the server
	done, err := srv.Connect(u)
	if err != nil {
		return StateError, fmt.Errorf("connect: %w", err)
	}
	d.server = srv
	d.serverDone = done

	return StateSync, nil
}
