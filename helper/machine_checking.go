package main

import (
	"context"
	"errors"
	"fmt"

	client "github.com/Liphium/neoroute/client/sdk/v2"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/Unbreathable/serverman-backend/helper/connector"
)

// stateChecking connects to the filestream WebSocket server.
func stateChecking(ctx context.Context, d *data, _ ServerState, _ input) (ServerState, error) {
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

	// Listen for all of the events (and do the proper state transitions on them)
	srv.OnExpired(func(c *client.Ctx, data blockbucket.ExpiredEvent) {
		current := d.machine.Current()
		if current.IsBridgeState() || current.IsServerState() || current == StateHosted || current == StateWaiting {
			go d.machine.SetAndCancel(d.ctx, StateAvailable, input{})
		}
	})
	srv.OnDisconnected(func(c *client.Ctx, data blockbucket.DisconnectedEvent) {
		if d.machine.Current().IsBridgeState() {
			go d.machine.SetAndCancel(d.ctx, StateBridgeBroken, input{})
		}
	})
	srv.OnReconnected(func(c *client.Ctx, data blockbucket.ReconnectedEvent) {
		if d.machine.Current() == StateBridgeBroken {
			// We don't need a resuming goroutine here cause the only states after this are non-auto states
			go d.machine.SetAndCancel(d.ctx, StateBridging, input{})
		}
	})
	srv.OnServerReady(func(c *client.Ctx, data blockbucket.ServerReadyEvent) {
		if d.machine.Current() == StateWaiting {
			go d.machine.SetAndCancel(d.ctx, StateHosted, input{})
		}
	})

	// We need to actually wait for the welcome event
	result := make(chan blockbucket.WelcomeEvent, 1)
	srv.OnWelcome(func(c *client.Ctx, data blockbucket.WelcomeEvent) {
		result <- data
	})

	// Try the connection to the server (after events to prevent racing)
	done, err := srv.Connect(u)
	if err != nil {
		return StateError, fmt.Errorf("connect: %w", err)
	}
	d.server = srv
	d.serverDone = done

	select {
	case <-ctx.Done():
		return StateError, errors.New("welcome event didn't arrive")
	case ev := <-result:
		d.token = ev.Token
		if ev.Waiting {
			return StateWaiting, nil
		} else if ev.Hosted {
			return StateHosted, nil
		} else {
			return StateAvailable, nil
		}
	}
}
