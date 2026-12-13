package main

import (
	"context"
	"errors"
	"net/url"
	"sync"

	"github.com/Unbreathable/serverman-backend/helper/connector"
	"github.com/Unbreathable/serverman-backend/helper/orchestrate"
	"github.com/Unbreathable/serverman-backend/helper/state"
)

var (
	ErrUserInterrupt = errors.New("user interrupt")
)

// States the state machine can have
type ServerState string

const (
	StateChecking  ServerState = "checking"
	StateWaiting   ServerState = "waiting"
	StateAvailable ServerState = "available"
	StateHosted    ServerState = "hosted"
	StateError     ServerState = "error"

	// During actual server creation
	StateSync           ServerState = "sync"
	StateStarting       ServerState = "starting"
	StateEula           ServerState = "eula"
	StateStarted        ServerState = "started"
	StateConnectionLost ServerState = "connection_lost"
	StateStopping       ServerState = "stopping"

	// During bridging
	StateBridging     ServerState = "bridging"
	StateBridged      ServerState = "bridged"
	StateBridgeBroken ServerState = "bridge_broken"
)

func (s ServerState) IsServerState() bool {
	switch s {
	case StateSync, StateStarting, StateEula, StateStarted, StateConnectionLost:
		return true
	default:
		return false
	}
}

func (s ServerState) IsBridgeState() bool {
	switch s {
	case StateBridging, StateBridged, StateBridgeBroken:
		return true
	default:
		return false
	}
}

// Actions that go into the state machine
type Action string

const (
	ActionJoin   Action = "join"
	ActionAccept Action = "accept"
	ActionHost   Action = "host"
	ActionStop   Action = "stop"
	ActionRetry  Action = "retry"
)

type input struct {
	Action Action
}

// StateEvent is pushed as JSON lines over the control socket whenever the state changes.
type StateEvent struct {
	State ServerState `json:"state"`
	Error string      `json:"error,omitempty"`
}

// isAutoState reports whether s should immediately run its handler when transitioned into.
// Resting states (like StateStarted, StateError, or an idle state) wait for user commands or events.
func isAutoState(s ServerState) bool {
	switch s {
	case StateChecking, StateSync, StateStarting, StateBridging, StateStopping, StateConnectionLost:
		return true
	default:
		return false
	}
}

// stepUntilResting sends in to m and keeps advancing through auto states until
// m lands on a resting state, returns an error, or ctx is canceled.
func stepUntilResting(ctx context.Context, m *state.Machine[ServerState, input, *data], in input) (ServerState, error) {
	next, err := m.Send(ctx, in)
	if err != nil {
		return next, err
	}
	for isAutoState(next) {
		next, err = m.Send(ctx, input{})
		if err != nil {
			return next, err
		}
	}
	return next, nil
}

type data struct {
	ctx       context.Context
	serverId  string
	rootDir   string
	serverDir string
	url       *url.URL
	cancel    context.CancelFunc

	cleanupOnce sync.Once

	token       string
	orchestrate *orchestrate.Orchestrate

	server     *connector.FileStreamConnector
	serverDone chan struct{}
	machine    *state.Machine[ServerState, input, *data]
}

// cleanupSession tears down any active hosting/bridging session while keeping the server WS open.
func (d *data) cleanupSession() {
	if d.orchestrate != nil {
		d.orchestrate.Close()
		d.orchestrate = nil
	}
}

func (d *data) cleanup() {
	d.cleanupOnce.Do(func() {
		d.cleanupSession()
		if d.server != nil {
			_ = d.server.Close()
			d.server = nil
		}
	})
}

func CreateMachine(ctx context.Context, url *url.URL, serverId, rootDir, serverDir string, onChange func(StateEvent)) (*state.Machine[ServerState, input, *data], error) {
	machineCtx, cancel := context.WithCancel(ctx)
	d := &data{
		ctx:       machineCtx,
		serverId:  serverId,
		rootDir:   rootDir,
		serverDir: serverDir,
		url:       url,
		cancel:    cancel,
	}
	context.AfterFunc(machineCtx, d.cleanup)

	// Actually create the state machine with all of the state and their functions
	builder := state.NewBuilder[ServerState, input](StateChecking, d).
		State(StateChecking, stateChecking).
		State(StateAvailable, stateAvailable).
		State(StateHosted, stateHosted).
		State(StateWaiting, stateWaiting).
		State(StateError, stateError).
		State(StateSync, stateSync).
		State(StateStarting, stateStarting).
		State(StateStarted, stateStarted).
		State(StateConnectionLost, stateConnectionLost).
		State(StateStopping, stateStopping).
		State(StateEula, stateEula)
	if onChange != nil {
		builder.OnChange(func(next ServerState, err error) {
			ev := StateEvent{State: next}
			if err != nil {
				ev.Error = err.Error()
			}
			onChange(ev)
		})
	}
	m := builder.Build(machineCtx)
	d.machine = m
	return m, nil
}

// This is the error state. It shuts down the state machine as well as cleaning up any left-over stuff.
func stateError(_ context.Context, d *data, _ ServerState, _ input) (ServerState, error) {
	d.cleanup()
	d.cancel()
	return StateError, nil
}
