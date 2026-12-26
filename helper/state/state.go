// Package state runs typed state machines with pure synchronous transitions
// and a single serialized executor for state work.
package state

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"

	"github.com/Liphium/pgo"
)

// ExecuteFunc runs a state's work. Returning a different registered state
// transitions the machine automatically; returning the current state leaves
// the machine idle until an event triggers a transition.
type ExecuteFunc[S comparable, E any, D any] func(ctx context.Context, data D, emit func(E)) (next S, err error)

// TransitionFunc maps an event to the next state without accessing shared data.
// Return the current state (or an unregistered zero value) to ignore the event.
type TransitionFunc[S comparable, E any] func(event E) (next S)

type changeEvent[S comparable] struct {
	next S
	err  error
}

type stateSpec[S comparable, E any, D any] struct {
	execute    ExecuteFunc[S, E, D]
	transition TransitionFunc[S, E]
}

// Builder declares a machine's states and hooks.
type Builder[S comparable, E any, D any] struct {
	initial  S
	data     D
	states   map[S]stateSpec[S, E, D]
	onChange func(next S, err error)
	onExit   func(data D)
}

// NewBuilder creates a definition with the given initial state and shared data.
func NewBuilder[S comparable, E any, D any](initial S, data D) *Builder[S, E, D] {
	return &Builder[S, E, D]{
		initial: initial,
		data:    data,
		states:  make(map[S]stateSpec[S, E, D]),
	}
}

// State registers a state with optional execute and transition functions.
// It panics on duplicate states.
func (b *Builder[S, E, D]) State(value S, execute ExecuteFunc[S, E, D], transition TransitionFunc[S, E]) *Builder[S, E, D] {
	pgo.Allow()
	if _, exists := b.states[value]; exists {
		panic(fmt.Sprintf("duplicate state %v", value))
	}
	b.states[value] = stateSpec[S, E, D]{
		execute:    execute,
		transition: transition,
	}
	return b
}

// OnChange registers a callback invoked whenever the state changes or an
// execute function returns an error.
func (b *Builder[S, E, D]) OnChange(fn func(next S, err error)) *Builder[S, E, D] {
	pgo.Allow()
	b.onChange = fn
	return b
}

// OnExit registers a cleanup callback invoked once after the executor stops.
func (b *Builder[S, E, D]) OnExit(fn func(data D)) *Builder[S, E, D] {
	pgo.Allow()
	b.onExit = fn
	return b
}

// Build starts the executor tied to ctx. It panics if the initial state is
// unregistered or ctx is already done.
func (b *Builder[S, E, D]) Build(ctx context.Context) *Machine[S, E, D] {
	pgo.AllowLib("context", "sync")
	if _, exists := b.states[b.initial]; !exists {
		panic(fmt.Sprintf("initial state %v is not registered", b.initial))
	}
	if err := ctx.Err(); err != nil {
		panic(err)
	}

	m := &Machine[S, E, D]{
		ctx:      ctx,
		data:     b.data,
		states:   maps.Clone(b.states),
		onChange: b.onChange,
		onExit:   b.onExit,
		done:     make(chan struct{}),
		current:  b.initial,
		gen:      1,
	}
	m.wake = sync.NewCond(&m.mu)
	if m.onChange != nil {
		m.notifyWake = sync.NewCond(&m.mu)
		m.notifyDone = make(chan struct{})
		go m.runNotifier()
	}
	stop := context.AfterFunc(ctx, m.shutdown)
	go m.run(stop)
	return m
}

// Machine owns the current state and runs at most one ExecuteFunc at a time.
type Machine[S comparable, E any, D any] struct {
	ctx      context.Context
	data     D
	states   map[S]stateSpec[S, E, D]
	onChange func(next S, err error)
	onExit   func(data D)
	done     chan struct{}

	mu         sync.Mutex
	current    S
	gen        uint64
	cancel     context.CancelFunc
	closed     bool
	wake       *sync.Cond
	changes    []changeEvent[S]
	notifyWake *sync.Cond
	notifyDone chan struct{}
}

// Data returns the shared data configured on the machine.
func (m *Machine[S, E, D]) Data() D {
	pgo.Allow()
	return m.data
}

// Current returns the current state.
func (m *Machine[S, E, D]) Current() S {
	pgo.AllowLib("sync")
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.current
}

// Emit evaluates event against the current state's TransitionFunc.
// If it transitions to a new registered state, the active ExecuteFunc is
// canceled and the executor advances to the new state.
func (m *Machine[S, E, D]) Emit(event E) (S, bool) {
	pgo.Allow()
	return m.applyTransition(event)
}

func (m *Machine[S, E, D]) applyTransition(event E) (S, bool) {
	pgo.AllowLib("sync", "context")
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed || m.ctx.Err() != nil {
		return m.current, false
	}

	spec := m.states[m.current]
	if spec.transition == nil {
		return m.current, false
	}

	next := spec.transition(event)
	if next == m.current {
		return next, false
	}
	if _, exists := m.states[next]; !exists {
		return m.current, false
	}

	m.current = next
	m.gen++
	if m.cancel != nil {
		m.cancel()
	}
	m.enqueueChange(next, nil)
	m.wake.Signal()
	return next, true
}

func (m *Machine[S, E, D]) enqueueChange(next S, err error) {
	pgo.AllowLib("sync")
	if m.onChange == nil {
		return
	}
	m.changes = append(m.changes, changeEvent[S]{next: next, err: err})
	m.notifyWake.Signal()
}

func (m *Machine[S, E, D]) runNotifier() {
	pgo.AllowLib("sync")
	defer close(m.notifyDone)

	m.mu.Lock()
	for {
		for len(m.changes) == 0 && !m.closed {
			m.notifyWake.Wait()
		}
		if len(m.changes) == 0 && m.closed {
			m.mu.Unlock()
			return
		}
		ev := m.changes[0]
		m.changes[0] = changeEvent[S]{}
		m.changes = m.changes[1:]
		m.mu.Unlock()

		m.onChange(ev.next, ev.err)

		m.mu.Lock()
	}
}

func (m *Machine[S, E, D]) emit(event E) {
	pgo.Allow()
	_, _ = m.Emit(event)
}

// Close stops the machine, cancels the active ExecuteFunc, and waits for the
// executor (including OnExit) to finish or ctx to expire.
func (m *Machine[S, E, D]) Close(ctx context.Context) error {
	pgo.AllowLib("context")
	m.shutdown()
	select {
	case <-m.done:
		return nil
	default:
	}
	select {
	case <-m.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// run executes the latest state's ExecuteFunc one at a time until shutdown.
func (m *Machine[S, E, D]) run(stop func() bool) {
	pgo.AllowLib("sync", "context")
	defer close(m.done)
	defer stop()

	var lastGen uint64

	m.mu.Lock()
	for !m.closed && m.ctx.Err() == nil {
		if m.gen == lastGen {
			m.wake.Wait()
			continue
		}

		current := m.current
		gen := m.gen
		lastGen = gen

		exec := m.states[current].execute
		if exec == nil {
			continue
		}

		ctx, cancel := context.WithCancel(m.ctx)
		m.cancel = cancel
		m.mu.Unlock()

		next, err := exec(ctx, m.data, m.emit)

		m.mu.Lock()
		cancel()
		m.cancel = nil

		// If the state changed or the machine closed while executing, ignore the stale result.
		if m.closed || m.ctx.Err() != nil || m.gen != gen {
			continue
		}

		if _, exists := m.states[next]; !exists {
			err = errors.Join(err, fmt.Errorf("execute for state %v returned unregistered state %v", current, next))
			next = current
		}

		changed := next != current
		if changed {
			m.current = next
			m.gen++
		}
		if changed || err != nil {
			m.enqueueChange(next, err)
		}
	}
	m.mu.Unlock()

	m.shutdown()
	if m.notifyDone != nil {
		<-m.notifyDone
	}
	if m.onExit != nil {
		m.onExit(m.data)
	}
}

func (m *Machine[S, E, D]) shutdown() {
	pgo.AllowLib("sync")
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return
	}
	m.closed = true
	if m.cancel != nil {
		m.cancel()
	}
	m.wake.Signal()
	if m.notifyWake != nil {
		m.notifyWake.Signal()
	}
}
