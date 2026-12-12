package main

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sync"

	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/Unbreathable/serverman-backend/helper/connector"
	"github.com/Unbreathable/serverman-backend/helper/state"
	"github.com/gofrs/flock"
)

var errSyncLocked = errors.New("server directory is already locked by another instance")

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
	ctx       context.Context
	serverId  string
	serverDir string
	url       *url.URL
	vm        *blockbucket.VersionManager
	storage   blockbucket.Storage
	lock      *flock.Flock
	cancel    context.CancelFunc

	cleanupOnce sync.Once

	versions   []blockbucket.Version
	syncers    []Syncer
	syncCtx    context.Context
	syncCancel context.CancelFunc
	syncErr    chan error

	server     *connector.FileStreamConnector
	serverDone chan struct{}
}

func (d *data) cleanup() {
	d.cleanupOnce.Do(func() {
		if d.syncCancel != nil {
			d.syncCancel()
			d.syncCancel = nil
		}
		if d.server != nil {
			_ = d.server.Close()
			d.server = nil
		}
		if d.vm != nil {
			_ = d.vm.Close()
			d.vm = nil
		}
		if d.storage != nil {
			_ = d.storage.Close()
			d.storage = nil
		}
		if d.lock != nil {
			_ = d.lock.Unlock()
			d.lock = nil
		}
	})
}

func CreateMachine(ctx context.Context, url *url.URL, serverId, serverDir string) (*state.Machine[ServerState, input, *data], error) {
	if err := os.MkdirAll(serverDir, 0o755); err != nil {
		return nil, fmt.Errorf("create server dir: %w", err)
	}

	fileLock := flock.New(filepath.Join(serverDir, "sync.lock"))
	locked, err := fileLock.TryLock()
	if err != nil {
		return nil, fmt.Errorf("acquire sync.lock: %w", err)
	}
	if !locked {
		return nil, errSyncLocked
	}

	vm, err := blockbucket.NewVersionManager(filepath.Join(serverDir, "versions.db"))
	if err != nil {
		_ = fileLock.Unlock()
		return nil, fmt.Errorf("version manager: %w", err)
	}
	storage, err := blockbucket.NewBadgerStorage(filepath.Join(serverDir, "storage"))
	if err != nil {
		_ = vm.Close()
		_ = fileLock.Unlock()
		return nil, fmt.Errorf("badger storage: %w", err)
	}

	machineCtx, cancel := context.WithCancel(ctx)
	d := &data{
		ctx:       machineCtx,
		serverId:  serverId,
		serverDir: serverDir,
		url:       url,
		vm:        vm,
		storage:   storage,
		lock:      fileLock,
		cancel:    cancel,
	}
	context.AfterFunc(machineCtx, d.cleanup)

	// Actually create the state machine with all of the state and their functions
	return state.NewBuilder[ServerState, input](StateChecking, d).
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
