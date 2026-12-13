package state

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMachineTransitions(t *testing.T) {
	type phase string
	const (
		idle phase = "idle"
		busy phase = "busy"
	)
	type input struct{ start bool }
	type sharedData struct{ steps int }
	stepFailed := errors.New("step failed")

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	data := &sharedData{}
	machine := NewBuilder[phase, input](idle, data).
		State(idle, func(_ context.Context, d *sharedData, current phase, in input) (phase, error) {
			d.steps++
			if in.start {
				return busy, nil
			}
			return current, nil
		}).
		State(busy, func(_ context.Context, d *sharedData, _ phase, in input) (phase, error) {
			d.steps++
			if in.start {
				return "unknown", stepFailed
			}
			return idle, stepFailed
		}).
		Build(ctx)

	require.Same(t, data, machine.Data())

	next, err := machine.Send(ctx, input{start: true})
	require.NoError(t, err)
	require.Equal(t, busy, next)

	next, err = machine.Send(ctx, input{start: true})
	require.ErrorIs(t, err, stepFailed)
	require.ErrorContains(t, err, "unregistered state")
	require.Equal(t, busy, next)

	next, err = machine.Send(ctx, input{})
	require.ErrorIs(t, err, stepFailed)
	require.Equal(t, idle, next)
	require.Equal(t, idle, machine.Current())
	require.Equal(t, 3, data.steps)
	require.NoError(t, machine.Close(ctx))
	_, err = machine.Send(ctx, input{})
	require.ErrorIs(t, err, ErrClosed)
}

func TestMachineSendAndCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		started := make(chan struct{})
		canceled := make(chan struct{})
		cleaned := make(chan struct{})
		machine := NewBuilder[string, string]("idle", struct{}{}).
			State("idle", func(step context.Context, _ struct{}, current, input string) (string, error) {
				if input == "reset" {
					return current, step.Err()
				}
				if input != "start" {
					return current, errors.New("unexpected input")
				}
				close(started)
				<-step.Done()
				close(canceled)
				select {
				case <-cleaned:
				case <-ctx.Done():
				}
				return "ready", nil
			}).
			State("ready", func(_ context.Context, _ struct{}, current, _ string) (string, error) {
				return current, errors.New("canceled transition was applied")
			}).
			Build(ctx)

		first := make(chan error, 1)
		go func() {
			_, err := machine.Send(ctx, "start")
			first <- err
		}()
		await(t, ctx, started)

		ahead := make(chan error, 1)
		go func() {
			_, err := machine.Send(ctx, "ahead")
			ahead <- err
		}()
		synctest.Wait()

		reset := make(chan result[string], 1)
		go func() {
			next, err := machine.SendAndCancel(ctx, "reset")
			reset <- result[string]{state: next, err: err}
		}()
		await(t, ctx, canceled)
		require.Equal(t, "idle", machine.Current())
		require.Empty(t, reset)
		require.ErrorIs(t, await(t, ctx, ahead), ErrSuperseded)

		close(cleaned)
		require.ErrorIs(t, await(t, ctx, first), context.Canceled)
		response := await(t, ctx, reset)
		require.NoError(t, response.err)
		require.Equal(t, "idle", response.state)
		require.NoError(t, machine.Close(ctx))
	})
}

func TestBuilderValidation(t *testing.T) {
	handler := func(_ context.Context, _ struct{}, current string, _ int) (string, error) {
		return current, nil
	}

	require.PanicsWithValue(t, "duplicate state idle", func() {
		NewBuilder[string, int]("idle", struct{}{}).State("idle", handler).State("idle", handler)
	})
	require.PanicsWithValue(t, "nil handler for state idle", func() {
		NewBuilder[string, int]("idle", struct{}{}).State("idle", nil)
	})
	require.PanicsWithValue(t, "initial state idle is not registered", func() {
		NewBuilder[string, int]("idle", struct{}{}).Build(t.Context())
	})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.PanicsWithValue(t, context.Canceled, func() {
		NewBuilder[string, int]("idle", struct{}{}).State("idle", handler).Build(ctx)
	})
}

func TestMachineBacklog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		const backlog = 64
		processed := make(chan int, backlog+2)
		machine := NewBuilder[string, int]("idle", struct{}{}).
			State("idle", func(step context.Context, _ struct{}, current string, input int) (string, error) {
				if input == 0 {
					<-step.Done()
				}
				processed <- input
				return current, step.Err()
			}).
			Build(ctx)
		defer machine.Close(ctx)

		send := func(ctx context.Context, input int) <-chan error {
			reply := make(chan error, 1)
			go func() {
				_, err := machine.Send(ctx, input)
				reply <- err
			}()
			synctest.Wait()
			return reply
		}
		active := send(ctx, 0)
		queuedCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		replies := make([]<-chan error, 0, backlog)
		for i := 1; i <= backlog; i++ {
			replies = append(replies, send(queuedCtx, i))
		}
		cancel()
		synctest.Wait()
		for _, reply := range replies {
			require.Len(t, reply, 1)
			require.ErrorIs(t, <-reply, context.Canceled)
		}

		_, err := machine.SendAndCancel(queuedCtx, -1)
		require.ErrorIs(t, err, context.Canceled)
		synctest.Wait()
		require.Empty(t, active)

		_, err = machine.SendAndCancel(ctx, backlog+1)
		require.NoError(t, err)
		require.ErrorIs(t, <-active, context.Canceled)
		require.Len(t, processed, 2)
		require.Equal(t, 0, <-processed)
		require.Equal(t, backlog+1, <-processed)
	})
}

func TestMachineParentCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		caller := t.Context()
		parent, cancel := context.WithCancel(caller)
		defer cancel()
		cleanup := make(chan struct{})
		defer close(cleanup)

		machine := NewBuilder[string, bool]("idle", struct{}{}).
			State("idle", func(step context.Context, _ struct{}, current string, active bool) (string, error) {
				if !active {
					return current, errors.New("queued input ran after shutdown")
				}
				<-step.Done()
				<-cleanup
				return current, step.Err()
			}).
			Build(parent)

		send := func(input bool) <-chan error {
			reply := make(chan error, 1)
			go func() {
				_, err := machine.Send(caller, input)
				reply <- err
			}()
			return reply
		}
		active := send(true)
		synctest.Wait()
		queued := send(false)
		synctest.Wait()
		cancel()
		synctest.Wait()

		require.Len(t, queued, 1)
		require.ErrorIs(t, <-queued, ErrClosed)
		require.Empty(t, active)
		_, err := machine.Send(caller, false)
		require.ErrorIs(t, err, ErrClosed)
		require.ErrorIs(t, machine.Close(parent), context.Canceled)
	})
}

func TestMachineSetAndCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var seenState string
		var seenInput string
		machine := NewBuilder[string, string, struct{}]("a", struct{}{}).
			State("a", func(ctx context.Context, _ struct{}, current string, input string) (string, error) {
				<-ctx.Done()
				return "a", ctx.Err()
			}).
			State("b", func(ctx context.Context, _ struct{}, current string, input string) (string, error) {
				seenState = current
				seenInput = input
				return "b", nil
			}).
			Build(ctx)
		defer func() { require.NoError(t, machine.Close(ctx)) }()

		// Unregistered target fails without disturbing state.
		_, err := machine.SetAndCancel(ctx, "missing", "nope")
		require.Error(t, err)
		require.Equal(t, "a", machine.Current())

		activeDone := make(chan error, 1)
		go func() {
			_, err := machine.Send(ctx, "block")
			activeDone <- err
		}()
		synctest.Wait()

		next, err := machine.SetAndCancel(ctx, "b", "jump")
		require.NoError(t, err)
		require.Equal(t, "b", next)
		require.Equal(t, "b", seenState)
		require.Equal(t, "jump", seenInput)
		require.ErrorIs(t, <-activeDone, context.Canceled)
	})
}

func await[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		require.NoError(t, ctx.Err())
		var zero T
		return zero
	}
}
