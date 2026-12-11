package main

import (
	"context"
	"fmt"
	"net/url"
	"path/filepath"

	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/Unbreathable/serverman-backend/helper/connector"
	"github.com/Unbreathable/serverman-backend/helper/state"
)

type ServerState string

// State machine flow
//
// Start: checking connects to the server + fetches the latest version history
//
// checking (do connection etc.) -> if there: sync (download files + sync everything)
//                               -> if error: error
//
// sync -> starting (start the server, when sync done)
//      -> if error: error
//
// starting -> on (server is on)
//          -> if error: error

const (
	StateChecking    ServerState = "checking"
	StateSync        ServerState = "sync"
	StateDownloading ServerState = "downloading"
	StateStarting    ServerState = "starting"
	StateOn          ServerState = "on"

	StateError ServerState = "error"
)

type input struct{}

type data struct {
	ctx      context.Context
	serverId string
	url      *url.URL
	vm       *blockbucket.VersionManager
	cancel   context.CancelFunc

	versions   []blockbucket.Version
	syncers    []Syncer
	syncCtx    context.Context
	syncCancel context.CancelFunc
	syncErr    chan error

	server     *connector.FileStreamConnector
	serverDone chan struct{}
}

func (d *data) cleanup() {
	if d.syncCancel != nil {
		d.syncCancel()
		d.syncCancel = nil
	}
	if d.vm != nil {
		_ = d.vm.Close()
		d.vm = nil
	}
	if d.server != nil {
		_ = d.server.Close()
		d.server = nil
	}
}

func CreateMachine(ctx context.Context, url *url.URL, serverId, serverDir string) (*state.Machine[ServerState, input, *data], error) {
	vm, err := blockbucket.NewVersionManager(filepath.Join(serverDir, "versions.db"))
	if err != nil {
		return nil, fmt.Errorf("version manager: %w", err)
	}

	machineCtx, cancel := context.WithCancel(ctx)

	// Actually create the state machine with all of the state and their functions
	return state.NewBuilder[ServerState, input](StateChecking, &data{
		ctx:      machineCtx,
		serverId: serverId,
		url:      url,
		vm:       vm,
		cancel:   cancel,
	}).
		State(StateChecking, stateChecking).
		State(StateError, stateError).
		State(StateSync, stateSync).
		State(StateStarting, stateStarting).
		Build(machineCtx), nil
}

// This is the error state. It shuts down the state machine as well as cleaning up any left-over stuff.
func stateError(_ context.Context, d *data, _ ServerState, _ input) (ServerState, error) {
	d.cleanup()
	d.cancel()
	return StateError, nil
}
