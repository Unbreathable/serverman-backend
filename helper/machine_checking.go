package main

import (
	"context"
	"errors"
	"fmt"

	client "github.com/Liphium/neoroute/client/sdk/v2"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/Unbreathable/serverman-backend/helper/connector"
)

// connectFilestream connects to the filestream WebSocket, wires all server event handlers,
// waits for the initial WelcomeEvent, and starts a disconnect watcher.
func connectFilestream(ctx context.Context, d *data, token, authToken string, emit func(input)) (*connector.FileStreamConnector, chan struct{}, blockbucket.WelcomeEvent, error) {
	pgo.Allow(connector.PermOnExpired, connector.PermOnDisconnected, connector.PermOnReconnected, connector.PermOnServerReady, connector.PermOnHostingStarted, connector.PermOnWelcome)
	pgo.AllowLib("net/url", "github.com/Unbreathable/serverman-backend/helper/connector", "github.com/Liphium/neoroute/client/sdk/v2", "github.com/Liphium/neoroute/client/transporter/websocket/v2")
	srv := connector.NewFileStreamConnector(client.Config{
		ErrorHandler: func(err error) {
			log.Error("sending went wrong", "err", err)
		},
	})

	u := d.url.JoinPath("servers", "filestream")
	q := u.Query()
	q.Set("id", d.serverId)
	q.Set("auth-token", authToken)
	if token != "" {
		q.Set("token", token)
	}
	u.RawQuery = q.Encode()

	// Listen for all server events before connecting to avoid races.
	srv.OnExpired(func(c *client.Ctx, _ blockbucket.ExpiredEvent) {
		emit(input{Event: EventExpired})
	})
	srv.OnDisconnected(func(c *client.Ctx, _ blockbucket.DisconnectedEvent) {
		emit(input{Event: EventDisconnected})
	})
	srv.OnReconnected(func(c *client.Ctx, _ blockbucket.ReconnectedEvent) {
		emit(input{Event: EventReconnected})
	})
	srv.OnServerReady(func(c *client.Ctx, _ blockbucket.ServerReadyEvent) {
		emit(input{Event: EventServerReady})
	})
	srv.OnHostingStarted(func(c *client.Ctx, _ blockbucket.HostingStartedEvent) {
		emit(input{Event: EventHostingStarted})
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
		go watchFilestreamDisconnect(d, srv, done, emit)
		return srv, done, ev, nil
	}
}

func watchFilestreamDisconnect(d *data, srv *connector.FileStreamConnector, done chan struct{}, emit func(input)) {
	select {
	case <-done:
	case <-d.ctx.Done():
		return
	}
	if d.ctx.Err() != nil || d.server != srv {
		return
	}

	emit(input{Event: EventConnectionLost})
}

// stateChecking connects to the filestream WebSocket server.
func stateChecking(ctx context.Context, d *data, emit func(input)) (ServerState, error) {
	pgo.Allow(connector.PermOnExpired, connector.PermOnDisconnected, connector.PermOnReconnected, connector.PermOnServerReady, connector.PermOnHostingStarted, connector.PermOnWelcome)
	srv, done, ev, err := connectFilestream(ctx, d, "", d.authToken, emit)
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
