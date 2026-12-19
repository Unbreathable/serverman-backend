package main

import (
	"context"

	"github.com/Unbreathable/serverman-backend/helper/bridge"
)

// stateBridging opens a local TCP server and starts forwarding to the server.
func stateBridging(ctx context.Context, d *data, emit func(input)) (ServerState, error) {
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
