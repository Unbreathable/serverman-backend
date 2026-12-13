// Package state runs typed state machines with serialized, cancellable handlers.
package state

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
)

// ErrClosed reports that a machine stopped accepting or processing queued inputs.
var ErrClosed = errors.New("state machine closed")

// ErrSuperseded reports that SendAndCancel discarded a queued input.
var ErrSuperseded = errors.New("state machine input superseded")

// Handler processes one input with the machine's shared data. Return current to stay in the same state.
// A declared next state is adopted even when err is non-nil, unless ctx was canceled.
type Handler[S comparable, I any, D any] func(ctx context.Context, data D, current S, input I) (next S, err error)

// Builder declares a machine's states.
type Builder[S comparable, I any, D any] struct {
	initial  S
	data     D
	handlers map[S]Handler[S, I, D]
	onChange func(next S, err error)
}

// NewBuilder creates a definition with the given initial state and shared data.
func NewBuilder[S comparable, I any, D any](initial S, data D) *Builder[S, I, D] {
	return &Builder[S, I, D]{
		initial: initial, data: data, handlers: make(map[S]Handler[S, I, D]),
	}
}

// State registers a handler. It panics for duplicate states and nil handlers.
func (b *Builder[S, I, D]) State(value S, handler Handler[S, I, D]) *Builder[S, I, D] {
	if _, exists := b.handlers[value]; exists {
		panic(fmt.Sprintf("duplicate state %v", value))
	}
	if handler == nil {
		panic(fmt.Sprintf("nil handler for state %v", value))
	}
	b.handlers[value] = handler
	return b
}

// OnChange registers a callback invoked whenever the machine transitions to a new state or returns an error.
func (b *Builder[S, I, D]) OnChange(fn func(next S, err error)) *Builder[S, I, D] {
	b.onChange = fn
	return b
}

// Build starts a worker tied to ctx. It panics if the initial state is
// unregistered or ctx is already done.
func (b *Builder[S, I, D]) Build(ctx context.Context) *Machine[S, I, D] {
	if _, exists := b.handlers[b.initial]; !exists {
		panic(fmt.Sprintf("initial state %v is not registered", b.initial))
	}
	if err := ctx.Err(); err != nil {
		panic(err)
	}

	m := &Machine[S, I, D]{
		ctx: ctx, data: b.data, handlers: maps.Clone(b.handlers), current: b.initial,
		onChange: b.onChange, done: make(chan struct{}),
	}
	m.wake = sync.NewCond(&m.mu)
	stop := context.AfterFunc(ctx, m.shutdown)
	go m.run(stop)
	return m
}

type request[S comparable, I any] struct {
	input      I
	forceState *S
	reply      chan result[S]
}

type result[S comparable] struct {
	state S
	err   error
}

// Machine serializes inputs in an unbounded FIFO and owns the current state.
type Machine[S comparable, I any, D any] struct {
	ctx      context.Context
	data     D
	handlers map[S]Handler[S, I, D]
	onChange func(next S, err error)
	done     chan struct{}

	mu      sync.Mutex
	current S
	queue   []request[S, I]
	cancel  context.CancelFunc
	closed  bool
	wake    *sync.Cond
}

// Data returns the immutable shared data value configured on the machine.
func (m *Machine[S, I, D]) Data() D {
	return m.data
}

// Current returns the last state accepted by the machine.
func (m *Machine[S, I, D]) Current() S {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.current
}

// Send admits an input and waits for its result. Canceling ctx only stops the
// caller's wait after admission. Close and SendAndCancel can discard queued inputs.
func (m *Machine[S, I, D]) Send(ctx context.Context, input I) (S, error) {
	return m.send(ctx, input, false, nil)
}

// SendAndCancel replaces queued inputs and cancels the active handler.
// The replacement runs after the active handler returns, in the same state.
// Admission must succeed before any queued inputs are discarded or canceled.
func (m *Machine[S, I, D]) SendAndCancel(ctx context.Context, input I) (S, error) {
	return m.send(ctx, input, true, nil)
}

// SetAndCancel cancels the active handler, discards queued inputs, transitions to
// target once the active handler unwinds, and runs target's handler with input.
func (m *Machine[S, I, D]) SetAndCancel(ctx context.Context, target S, input I) (S, error) {
	if _, exists := m.handlers[target]; !exists {
		return m.Current(), fmt.Errorf("unregistered target state %v", target)
	}
	return m.send(ctx, input, true, &target)
}

// Close stops admission, cancels the active handler, and discards queued inputs.
// The caller's context bounds the wait for the worker to exit.
func (m *Machine[S, I, D]) Close(ctx context.Context) error {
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

// send appends the request and waits for its reply.
func (m *Machine[S, I, D]) send(ctx context.Context, input I, interrupt bool, forceState *S) (S, error) {
	m.mu.Lock()
	if m.closed || m.ctx.Err() != nil {
		current := m.current
		m.mu.Unlock()
		return current, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		current := m.current
		m.mu.Unlock()
		return current, err
	}

	reply := make(chan result[S], 1)
	if interrupt {
		m.discardQueue(ErrSuperseded)
		if m.cancel != nil {
			m.cancel()
		}
	}
	m.queue = append(m.queue, request[S, I]{input: input, forceState: forceState, reply: reply})
	m.wake.Signal()
	m.mu.Unlock()

	select {
	case response := <-reply:
		return response.state, response.err
	case <-ctx.Done():
		return m.Current(), ctx.Err()
	}
}

// run dispatches one request at a time until shutdown.
func (m *Machine[S, I, D]) run(stop func() bool) {
	defer close(m.done)
	defer stop()

	m.mu.Lock()
	for !m.closed && m.ctx.Err() == nil {
		if len(m.queue) == 0 {
			m.wake.Wait()
			continue
		}

		req := m.queue[0]
		clear(m.queue[:1])
		m.queue = m.queue[1:]
		if len(m.queue) == 0 {
			m.queue = nil
		}
		if req.forceState != nil {
			m.current = *req.forceState
		}
		current := m.current
		ctx, cancel := context.WithCancel(m.ctx)
		m.cancel = cancel
		m.mu.Unlock()

		next, err := m.handlers[current](ctx, m.data, current, req.input)

		m.mu.Lock()
		// Check for interruption before canceling the context for cleanup.
		contextErr := ctx.Err()
		cancel()
		m.cancel = nil
		prev := current
		if contextErr != nil {
			if err == nil {
				err = contextErr
			} else if !errors.Is(err, contextErr) {
				err = errors.Join(contextErr, err)
			}
		} else if _, exists := m.handlers[next]; exists {
			m.current = next
		} else {
			err = errors.Join(err, fmt.Errorf("handler for state %v returned unregistered state %v", current, next))
		}
		finalState := m.current
		notify := m.onChange != nil && (finalState != prev || err != nil)
		req.reply <- result[S]{state: finalState, err: err}
		if notify {
			m.mu.Unlock()
			m.onChange(finalState, err)
			m.mu.Lock()
		}
	}
	m.mu.Unlock()
	m.shutdown()
}

// shutdown releases queued callers without waiting for the active handler.
func (m *Machine[S, I, D]) shutdown() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return
	}
	m.closed = true
	if m.cancel != nil {
		m.cancel()
	}
	m.discardQueue(ErrClosed)
	m.wake.Signal()
}

// discardQueue releases queued callers while m.mu is held.
func (m *Machine[S, I, D]) discardQueue(err error) {
	for _, req := range m.queue {
		req.reply <- result[S]{state: m.current, err: err}
	}
	m.queue = nil
}
