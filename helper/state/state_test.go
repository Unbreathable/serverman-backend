package state

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMachineAutoAdvanceAndEmit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		type phase string
		const (
			initPhase  phase = "init"
			idlePhase  phase = "idle"
			workPhase  phase = "work"
			donePhase  phase = "done"
			errorPhase phase = "error"
		)
		type sharedData struct{ ran []phase }
		data := &sharedData{}

		var (
			mu      sync.Mutex
			changes []phase
		)

		m := NewBuilder[phase, string](initPhase, data).
			State(initPhase, func(_ context.Context, d *sharedData, _ func(string)) (phase, error) {
				d.ran = append(d.ran, initPhase)
				return idlePhase, nil
			}, nil).
			State(idlePhase, nil, func(ev string) phase {
				if ev == "go" {
					return workPhase
				}
				return idlePhase
			}).
			State(workPhase, func(_ context.Context, d *sharedData, _ func(string)) (phase, error) {
				d.ran = append(d.ran, workPhase)
				return donePhase, nil
			}, nil).
			State(donePhase, nil, nil).
			State(errorPhase, nil, nil).
			OnChange(func(next phase, _ error) {
				mu.Lock()
				changes = append(changes, next)
				mu.Unlock()
			}).
			Build(ctx)

		synctest.Wait()
		require.Same(t, data, m.Data())
		require.Equal(t, idlePhase, m.Current())

		// Ignored event does not transition.
		cur, ok := m.Emit("nope")
		require.False(t, ok)
		require.Equal(t, idlePhase, cur)

		// Valid event transitions synchronously and runs workPhase -> donePhase.
		cur, ok = m.Emit("go")
		require.True(t, ok)
		require.Equal(t, workPhase, cur)

		synctest.Wait()
		require.Equal(t, donePhase, m.Current())
		require.Equal(t, []phase{initPhase, workPhase}, data.ran)

		mu.Lock()
		require.Equal(t, []phase{idlePhase, workPhase, donePhase}, changes)
		mu.Unlock()

		require.NoError(t, m.Close(ctx))
		_, ok = m.Emit("go")
		require.False(t, ok)
	})
}

func TestMachineCancelAndWaitBeforeNextExecute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		started := make(chan struct{})
		unblock := make(chan struct{})
		secondStarted := make(chan struct{})

		m := NewBuilder[string, string]("slow", struct{}{}).
			State("slow", func(execCtx context.Context, _ struct{}, _ func(string)) (string, error) {
				close(started)
				<-execCtx.Done()
				<-unblock
				// Stale return value must be ignored.
				return "stale", nil
			}, func(ev string) string {
				if ev == "cancel" {
					return "next"
				}
				return "slow"
			}).
			State("next", func(_ context.Context, _ struct{}, _ func(string)) (string, error) {
				close(secondStarted)
				return "next", nil
			}, nil).
			State("stale", nil, nil).
			Build(ctx)

		<-started

		// Transition immediately cancels slow's ctx, but next does not start until slow exits.
		cur, ok := m.Emit("cancel")
		require.True(t, ok)
		require.Equal(t, "next", cur)
		require.Equal(t, "next", m.Current())

		synctest.Wait()
		select {
		case <-secondStarted:
			t.Fatal("next started before slow exited")
		default:
		}

		close(unblock)
		synctest.Wait()
		<-secondStarted
		require.Equal(t, "next", m.Current())

		require.NoError(t, m.Close(ctx))
	})
}

func TestMachineOnExitAndErrorNotification(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		boom := errors.New("boom")
		var (
			gotErr error
			exited bool
		)

		m := NewBuilder[string, string]("run", struct{}{}).
			State("run", func(_ context.Context, _ struct{}, _ func(string)) (string, error) {
				return "failed", boom
			}, nil).
			State("failed", nil, nil).
			OnChange(func(_ string, err error) {
				gotErr = err
			}).
			OnExit(func(_ struct{}) {
				exited = true
			}).
			Build(ctx)

		synctest.Wait()
		require.Equal(t, "failed", m.Current())
		require.ErrorIs(t, gotErr, boom)
		require.False(t, exited)

		require.NoError(t, m.Close(ctx))
		require.True(t, exited)
	})
}

func TestBuilderValidation(t *testing.T) {
	require.Panics(t, func() {
		NewBuilder[string, string]("a", struct{}{}).
			State("a", nil, nil).
			State("a", nil, nil)
	})
	require.Panics(t, func() {
		NewBuilder[string, string]("missing", struct{}{}).
			State("a", nil, nil).
			Build(t.Context())
	})
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.Panics(t, func() {
		NewBuilder[string, string]("a", struct{}{}).
			State("a", nil, nil).
			Build(canceled)
	})
}

func TestMachineOnChangeStrictOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		firstEntered := make(chan struct{})
		releaseFirst := make(chan struct{})
		var (
			mu     sync.Mutex
			events []string
		)

		m := NewBuilder[string, string]("a", struct{}{}).
			State("a", nil, func(ev string) string {
				if ev == "to-b" {
					return "b"
				}
				return "a"
			}).
			State("b", nil, func(ev string) string {
				if ev == "to-c" {
					return "c"
				}
				return "b"
			}).
			State("c", nil, nil).
			OnChange(func(next string, _ error) {
				if next == "b" {
					close(firstEntered)
					<-releaseFirst
				}
				mu.Lock()
				events = append(events, next)
				mu.Unlock()
			}).
			Build(ctx)

		_, ok := m.Emit("to-b")
		require.True(t, ok)
		<-firstEntered

		// Transition b -> c while onChange("b") is still blocked.
		_, ok = m.Emit("to-c")
		require.True(t, ok)
		require.Equal(t, "c", m.Current())

		close(releaseFirst)
		require.NoError(t, m.Close(ctx))

		mu.Lock()
		require.Equal(t, []string{"b", "c"}, events)
		mu.Unlock()
	})
}
