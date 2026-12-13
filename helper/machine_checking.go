package main

import (
	"context"
	"errors"
	"fmt"

	client "github.com/Liphium/neoroute/client/sdk/v2"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/Unbreathable/serverman-backend/helper/connector"
)

// connectFilestream connects to the filestream WebSocket, wires all server event handlers,
// waits for the initial WelcomeEvent, and starts a disconnect watcher.
func connectFilestream(ctx context.Context, d *data, token string) (*connector.FileStreamConnector, chan struct{}, blockbucket.WelcomeEvent, error) {
	srv := connector.NewFileStreamConnector(client.Config{
		ErrorHandler: func(err error) {
			log.Error("sending went wrong", "err", err)
		},
	})

	u := d.url.JoinPath("servers", "filestream")
	q := u.Query()
	q.Set("id", d.serverId)
	if token != "" {
		q.Set("token", token)
	}
	u.RawQuery = q.Encode()

	// Listen for all server events before connecting to avoid races.
	srv.OnExpired(func(c *client.Ctx, _ blockbucket.ExpiredEvent) {
		current := d.machine.Current()
		if current.IsBridgeState() || current.IsServerState() || current == StateHosted || current == StateWaiting {
			go d.machine.SetAndCancel(d.ctx, StateAvailable, input{})
		}
	})
	srv.OnDisconnected(func(c *client.Ctx, _ blockbucket.DisconnectedEvent) {
		if d.machine.Current().IsBridgeState() {
			go d.machine.SetAndCancel(d.ctx, StateBridgeBroken, input{})
		}
	})
	srv.OnReconnected(func(c *client.Ctx, _ blockbucket.ReconnectedEvent) {
		if d.machine.Current() == StateBridgeBroken {
			go d.machine.SetAndCancel(d.ctx, StateBridging, input{})
		}
	})
	srv.OnServerReady(func(c *client.Ctx, _ blockbucket.ServerReadyEvent) {
		if d.machine.Current() == StateWaiting {
			go d.machine.SetAndCancel(d.ctx, StateHosted, input{})
		}
	})

	result := make(chan blockbucket.WelcomeEvent, 1)
	srv.OnWelcome(func(c *client.Ctx, ev blockbucket.WelcomeEvent) {
		select {
		case result <- ev:
		default:
		}
	})

	done, err := srv.Connect(u)
	if err != nil {
		return nil, nil, blockbucket.WelcomeEvent{}, fmt.Errorf("connect: %w", err)
	}

	select {
	case <-ctx.Done():
		_ = srv.Close()
		return nil, nil, blockbucket.WelcomeEvent{}, errors.New("welcome event didn't arrive")
	case <-done:
		return nil, nil, blockbucket.WelcomeEvent{}, errors.New("connection closed before welcome event")
	case ev := <-result:
		go watchFilestreamDisconnect(d, srv, done)
		return srv, done, ev, nil
	}
}

func watchFilestreamDisconnect(d *data, srv *connector.FileStreamConnector, done chan struct{}) {
	select {
	case <-done:
	case <-d.ctx.Done():
		return
	}
	if d.ctx.Err() != nil || d.server != srv {
		return
	}

	if d.machine.Current() == StateStarted {
		_, _ = d.machine.SetAndCancel(d.ctx, StateConnectionLost, input{})
	} else {
		_, _ = d.machine.SetAndCancel(d.ctx, StateError, input{})
	}
}

// stateChecking connects to the filestream WebSocket server.
func stateChecking(ctx context.Context, d *data, _ ServerState, _ input) (ServerState, error) {
	srv, done, ev, err := connectFilestream(ctx, d, "")
	if err != nil {
		return StateError, err
	}
	d.server = srv
	d.serverDone = done
	d.token = ev.Token

	if ev.Waiting {
		return StateWaiting, nil
	}
	if ev.Hosted {
		return StateHosted, nil
	}
	return StateAvailable, nil
}
