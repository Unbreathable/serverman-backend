package main

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"sync"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/helper/bridge"
	"github.com/Unbreathable/serverman-backend/helper/connector"
	"github.com/Unbreathable/serverman-backend/helper/orchestrate"
	"github.com/Unbreathable/serverman-backend/helper/state"
	"github.com/gofrs/flock"
)

var (
	ErrUserInterrupt = errors.New("user interrupt")
	ErrLocked        = errors.New("another server is already running")
)

// States the state machine can have
type ServerState string

const (
	StateChecking  ServerState = "checking"
	StateWaiting   ServerState = "waiting"
	StateAvailable ServerState = "available"
	StateHosted    ServerState = "hosted"
	StateError     ServerState = "error"
	StateExiting   ServerState = "exiting"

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

// Events that are emitted inside of the application
type Event string

const (
	EventExpired               Event = "expired"
	EventDisconnected          Event = "disconnected"
	EventHostingStarted        Event = "hosting_started"
	EventReconnected           Event = "reconnected"
	EventServerReady           Event = "server_ready"
	EventConnectionLost        Event = "connection_lost"
	EventOrchestrateFatalError Event = "orchestrate_fatal_error"
	EventServerExited          Event = "server_exited"
	EventBridgeExited          Event = "bridge_exited"
)

type trigger interface{ isTrigger() }

func (Action) isTrigger() {}
func (Event) isTrigger()  {}

type input struct {
	Action Action
	Event  Event
}

type transitionRule struct {
	triggers []trigger
	target   ServerState
}

func when(triggers ...trigger) transitionRule {
	return transitionRule{triggers: triggers}
}

func (r transitionRule) to(target ServerState) transitionRule {
	r.target = target
	return r
}

func transitions(current ServerState, rules ...transitionRule) state.TransitionFunc[ServerState, input] {
	m := make(map[trigger]ServerState)
	for _, rule := range rules {
		for _, t := range rule.triggers {
			m[t] = rule.target
		}
	}
	return func(in input) ServerState {
		var key trigger
		if in.Action != "" {
			key = in.Action
		} else if in.Event != "" {
			key = in.Event
		} else {
			return current
		}
		if next, ok := m[key]; ok {
			return next
		}
		return current
	}
}

// For states that only need to call cleanup
func createCleanup(state ServerState) state.ExecuteFunc[ServerState, input, *data] {
	return func(ctx context.Context, data *data, emit func(input)) (ServerState, error) {
		data.cleanupSession()
		return state, nil
	}
}

// StateEvent is pushed as JSON lines over the control socket whenever the state changes.
type StateEvent struct {
	State ServerState `json:"state"`
	Error string      `json:"error,omitempty"`
	Port  uint        `json:"port,omitempty"`
}

type data struct {
	ctx       context.Context
	serverId  string
	rootDir   string
	serverDir string
	authToken string
	url       *url.URL
	cancel    context.CancelFunc

	generalLock *flock.Flock
	cleanupOnce sync.Once

	token       string
	orchestrate *orchestrate.Orchestrate
	bridge      *bridge.Bridge
	port        uint

	server     *connector.FileStreamConnector
	serverDone chan struct{}
	machine    *state.Machine[ServerState, input, *data]
}

// cleanupSession tears down any active hosting/bridging session while keeping the server WS open.
func (d *data) cleanupSession() {
	pgo.Allow(connector.PermSendBridgeAbort)
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/helper/orchestrate", "github.com/Unbreathable/serverman-backend/helper/bridge", "sync")
	if d.orchestrate != nil {
		d.orchestrate.Close()
		d.orchestrate = nil
	}
	if d.bridge != nil {
		d.bridge.Close()
		d.bridge = nil
	}
}

func (d *data) cleanup() {
	pgo.AllowLib("sync")
	d.cleanupOnce.Do(func() {
		d.cleanupSession()
		if d.server != nil {
			_ = d.server.Close()
			d.server = nil
		}

		_ = d.generalLock.Unlock()
	})
}

func CreateMachine(ctx context.Context, url *url.URL, serverId, rootDir, serverDir, authToken string, onChange func(StateEvent)) (*state.Machine[ServerState, input, *data], error) {
	pgo.AllowLib("context", "sync", "path/filepath", "github.com/gofrs/flock")

	lock := flock.New(filepath.Join(rootDir, "start.lock"))
	locked, err := lock.TryLock()
	if err != nil {
		return nil, fmt.Errorf("acquire start.lock: %w", err)
	}
	if !locked {
		return nil, ErrLocked
	}

	machineCtx, cancel := context.WithCancel(ctx)
	d := &data{
		ctx:         machineCtx,
		serverId:    serverId,
		rootDir:     rootDir,
		serverDir:   serverDir,
		authToken:   authToken,
		url:         url,
		cancel:      cancel,
		generalLock: lock,
	}
	context.AfterFunc(machineCtx, d.cleanup)

	// Actually create the state machine with all of the state and their functions
	builder := state.NewBuilder[ServerState, input](StateChecking, d).
		State(StateChecking, stateChecking, transitions(StateChecking,
			when(EventConnectionLost).to(StateError),
			when(ActionStop).to(StateExiting),
		)).
		State(StateAvailable, createCleanup(StateAvailable), transitions(StateAvailable,
			when(EventConnectionLost).to(StateError),
			when(EventHostingStarted).to(StateWaiting),
			when(EventServerReady).to(StateHosted),
			when(ActionStop).to(StateExiting),
			when(ActionHost).to(StateSync),
		)).
		State(StateHosted, createCleanup(StateHosted), transitions(StateHosted,
			when(EventConnectionLost).to(StateError),
			when(ActionStop).to(StateExiting),
			when(ActionJoin).to(StateBridging),
			when(EventExpired).to(StateAvailable),
		)).
		State(StateWaiting, createCleanup(StateWaiting), transitions(StateWaiting,
			when(EventConnectionLost).to(StateError),
			when(ActionStop).to(StateExiting),
			when(EventServerReady).to(StateHosted),
			when(EventExpired).to(StateAvailable),
		)).
		State(StateError, createEndState(StateError), nil).
		State(StateExiting, createEndState(StateExiting), nil).

		// Server states
		State(StateSync, stateSync, transitions(StateSync,
			when(EventConnectionLost, EventOrchestrateFatalError).to(StateError),
			when(ActionStop).to(StateExiting),
			when(EventExpired).to(StateAvailable),
		)).
		State(StateStarting, stateStarting, transitions(StateStarting,
			when(EventConnectionLost, EventServerExited, EventOrchestrateFatalError).to(StateError),
			when(EventExpired).to(StateAvailable),
			when(ActionStop).to(StateExiting),
		)).
		State(StateStarted, nil, transitions(StateStarted,
			when(EventConnectionLost).to(StateConnectionLost),
			when(ActionStop, EventServerExited, EventOrchestrateFatalError, EventExpired).to(StateStopping),
		)).
		State(StateConnectionLost, stateConnectionLost, transitions(StateConnectionLost,
			when(EventOrchestrateFatalError, EventServerExited).to(StateError),
			when(ActionStop).to(StateExiting),
		)).
		State(StateStopping, stateStopping, transitions(StateStopping,
			when(EventOrchestrateFatalError).to(StateError),
			when(ActionStop).to(StateExiting),
		)).
		State(StateEula, stateEula, transitions(StateEula,
			when(ActionAccept).to(StateStarting),
			when(EventConnectionLost, EventOrchestrateFatalError).to(StateError),
			when(EventExpired).to(StateAvailable),
			when(ActionStop).to(StateExiting),
		)).

		// Bridge states
		State(StateBridging, stateBridging, transitions(StateBridging,
			when(EventConnectionLost, EventExpired).to(StateError),
			when(ActionStop).to(StateExiting),
		)).
		State(StateBridged, nil, transitions(StateBridged,
			when(ActionStop).to(StateExiting),
			when(EventConnectionLost, EventExpired).to(StateError),
			when(EventBridgeExited).to(StateExiting),
		))
	if onChange != nil {
		builder.OnChange(func(next ServerState, err error) {
			ev := StateEvent{State: next}
			if err != nil {
				ev.Error = err.Error()
			}
			if next == StateBridged || next == StateStarted {
				ev.Port = d.port
			}
			onChange(ev)
		})
	}
	m := builder.Build(machineCtx)
	d.machine = m
	return m, nil
}

// End states shut down the state machine as well as cleaning up any left-over stuff.
func createEndState(state ServerState) func(context.Context, *data, func(input)) (ServerState, error) {
	return func(ctx context.Context, d *data, f func(input)) (ServerState, error) {
		d.cleanup()
		d.cancel()
		return state, nil
	}
}
