package main

import (
	"context"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMachine_CheckingErrorWindsDown(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// Unreachable URL should fail connect in StateChecking and transition to StateError
	u, err := url.Parse("ws://127.0.0.1:1/ws?id=test")
	require.NoError(t, err)

	events := make(chan StateEvent, 4)
	dir := t.TempDir()
	m, err := CreateMachine(ctx, u, "hello", dir, filepath.Join(dir, "server"), "", func(ev StateEvent) {
		events <- ev
	})
	require.NoError(t, err)
	defer m.Close(ctx)

	// StateChecking fails to connect -> transitions to StateError with an error
	select {
	case ev := <-events:
		require.Equal(t, StateError, ev.State)
		require.NotEmpty(t, ev.Error)
	case <-ctx.Done():
		t.Fatal("timed out waiting for StateError")
	}

	// StateError cancels machineCtx and winds down the machine
	require.NoError(t, m.Close(ctx))
	require.Equal(t, StateError, m.Current())

	// Subsequent emits are ignored once closed
	_, ok := m.Emit(input{Action: ActionHost})
	require.False(t, ok)
}
