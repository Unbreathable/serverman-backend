package main

import (
	"context"
	"fmt"

	client "github.com/Liphium/neoroute/client/sdk/v2"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/Unbreathable/serverman-backend/helper/connector"
)

// This state checks the current connection and fetches the latest version history.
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

	// Fetch the latest version history
	seq, err := d.vm.LatestSeq()
	if err != nil {
		return StateError, fmt.Errorf("latest seq: %w", err)
	}
	if seq == 0 {
		res, err := d.server.SendVersionsAll()
		if err != nil {
			return StateError, fmt.Errorf("send versions all: %w", err)
		}
		d.versions = res.Versions
	} else {
		res, err := d.server.SendVersionsSince(blockbucket.VersionsSinceRequest{
			Since: seq,
		})
		if err != nil {
			return StateError, fmt.Errorf("send versions since: %w", err)
		}
		d.versions = res.Versions
	}

	return StateSync, nil
}
