package main

import (
	"context"
	"errors"
	"time"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/helper/connector"
)

const (
	reconnectWindow   = 30 * time.Second
	reconnectInterval = 2 * time.Second
)

// stateConnectionLost keeps the Minecraft server running while attempting to reconnect
// within the backend's 30-second grace window using the existing lock token.
func stateConnectionLost(ctx context.Context, d *data, emit func(input)) (ServerState, error) {
	pgo.Allow(
		connector.PermSendStartHosting,
		connector.PermSendBridgeAbort,
		connector.PermOnExpired,
		connector.PermOnDisconnected,
		connector.PermOnReconnected,
		connector.PermOnServerReady,
		connector.PermOnHostingStarted,
		connector.PermOnWelcome,
	)
	pgo.AllowLib("context", "log/slog", "time", "github.com/Unbreathable/serverman-backend/helper/connector", "github.com/Liphium/neoroute/client/sdk/v2")
	deadline := time.NewTimer(reconnectWindow)
	defer deadline.Stop()

	ticker := time.NewTicker(reconnectInterval)
	defer ticker.Stop()

	tryReconnect := func() (ServerState, bool) {
		attemptCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()

		srv, done, ev, err := connectFilestream(attemptCtx, d, d.token, d.authToken, emit)
		if err != nil {
			log.Warn("reconnect attempt failed", "err", err)
			return "", false
		}

		d.server = srv
		d.serverDone = done
		d.token = ev.Token

		if err := srv.SendStartHosting(); err != nil {
			log.Warn("host lock expired or taken on reconnect, stopping local server", "err", err)
			d.cleanupSession()
			if ev.Waiting {
				return StateWaiting, true
			}
			if ev.Hosted {
				return StateHosted, true
			}
			return StateAvailable, true
		}

		log.Info("reconnected and reclaimed host lock")
		return StateStarted, true
	}

	// Try once immediately before waiting for the first tick.
	if next, done := tryReconnect(); done {
		return next, nil
	}

	for {
		select {
		case <-ctx.Done():
			return StateConnectionLost, ctx.Err()
		case <-deadline.C:
			d.cleanupSession()
			return StateError, errors.New("connection lost: reconnect timed out")
		case <-ticker.C:
			if next, done := tryReconnect(); done {
				return next, nil
			}
		}
	}
}
