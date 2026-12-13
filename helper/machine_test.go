package main

import (
	"context"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"github.com/Unbreathable/serverman-backend/helper/state"
	"github.com/stretchr/testify/require"
)

func TestMachine_CheckingErrorWindsDown(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// Unreachable URL should fail connect in StateChecking and transition to StateError
	u, err := url.Parse("ws://127.0.0.1:1/ws?id=test")
	require.NoError(t, err)

	dir := t.TempDir()
	m, err := CreateMachine(ctx, u, "hello", dir, filepath.Join(dir, "server"), nil)
	require.NoError(t, err)
	defer m.Close(ctx)

	require.Equal(t, StateChecking, m.Current())

	// Step 1: StateChecking fails to connect -> transitions to StateError
	next, err := m.Send(ctx, input{})
	require.Error(t, err)
	require.Equal(t, StateError, next)

	// Step 2: StateError cleans up and winds down the machine
	next, err = m.Send(ctx, input{})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, StateError, next)

	// Subsequent sends fail with ErrClosed
	_, err = m.Send(ctx, input{})
	require.ErrorIs(t, err, state.ErrClosed)
}
