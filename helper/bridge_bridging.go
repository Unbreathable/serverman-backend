package main

import (
	"context"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/helper/bridge"
	"github.com/Unbreathable/serverman-backend/helper/connector"
)

// stateBridging opens a local TCP server and starts forwarding to the server.
func stateBridging(ctx context.Context, d *data, emit func(input)) (ServerState, error) {
	pgo.Allow(connector.PermSendBridgeAbort)
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/helper/bridge", "net")
	if d.bridge != nil {
		d.bridge.Close()
	}

	b, err := bridge.StartBridge(d.server, func(err error) {
		emit(input{Event: EventBridgeExited})
	})
	if err != nil {
		return StateError, err
	}
	d.bridge = b
	d.port = b.Port()

	return StateBridged, nil
}
