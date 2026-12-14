package util

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestJobPool_Do_SuccessAndError(t *testing.T) {
	pool := NewJobPool(2)
	defer pool.Close()

	var ran atomic.Bool
	err := pool.Do(context.Background(), func(ctx context.Context) error {
		ran.Store(true)
		return nil
	})
	require.NoError(t, err)
	assert.True(t, ran.Load())

	wantErr := errors.New("boom")
	err = pool.Do(context.Background(), func(ctx context.Context) error {
		return wantErr
	})
	assert.ErrorIs(t, err, wantErr)
}

func TestJobPool_ConcurrencyLimit(t *testing.T) {
	const maxWorkers = 4
	const totalJobs = 20

	pool := NewJobPool(maxWorkers)
	defer pool.Close()

	var active atomic.Int32
	var maxObserved atomic.Int32
	var completed atomic.Int32

	var wg sync.WaitGroup
	for range totalJobs {
		wg.Go(func() {
			err := pool.Do(context.Background(), func(ctx context.Context) error {
				cur := active.Add(1)
				for {
					prev := maxObserved.Load()
					if cur <= prev || maxObserved.CompareAndSwap(prev, cur) {
						break
					}
				}
				time.Sleep(15 * time.Millisecond)
				active.Add(-1)
				completed.Add(1)
				return nil
			})
			assert.NoError(t, err)
		})
	}
	wg.Wait()

	assert.Equal(t, int32(totalJobs), completed.Load())
	assert.LessOrEqual(t, maxObserved.Load(), int32(maxWorkers))
	assert.Equal(t, int32(maxWorkers), maxObserved.Load())
}

func TestJobPool_CallerContextCanceledWhileWaiting(t *testing.T) {
	pool := NewJobPool(1)
	defer pool.Close()

	started := make(chan struct{})
	release := make(chan struct{})

	var wg sync.WaitGroup
	wg.Go(func() {
		_ = pool.Do(context.Background(), func(ctx context.Context) error {
			close(started)
			<-release
			return nil
		})
	})
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	err := pool.Do(ctx, func(ctx context.Context) error {
		t.Fatal("handler should not have been called")
		return nil
	})
	assert.ErrorIs(t, err, context.DeadlineExceeded)

	close(release)
	wg.Wait()
}

func TestJobPool_CallerContextCanceledWhileRunning(t *testing.T) {
	pool := NewJobPool(1)
	defer pool.Close()

	ctx, cancel := context.WithCancel(context.Background())

	err := pool.Do(ctx, func(jobCtx context.Context) error {
		cancel()
		<-jobCtx.Done()
		return jobCtx.Err()
	})
	assert.ErrorIs(t, err, context.Canceled)
}

func TestJobPool_CallerContextIsolation(t *testing.T) {
	pool := NewJobPool(2)
	defer pool.Close()

	otherStarted := make(chan struct{})
	canceledDone := make(chan struct{})

	otherErr := make(chan error, 1)
	go func() {
		otherErr <- pool.Do(context.Background(), func(jobCtx context.Context) error {
			close(otherStarted)
			<-canceledDone
			assert.NoError(t, jobCtx.Err())
			return nil
		})
	}()
	<-otherStarted

	ctx, cancel := context.WithCancel(context.Background())
	err := pool.Do(ctx, func(jobCtx context.Context) error {
		cancel()
		<-jobCtx.Done()
		return jobCtx.Err()
	})
	assert.ErrorIs(t, err, context.Canceled)
	close(canceledDone)

	assert.NoError(t, <-otherErr)
}

func TestJobPool_CloseCancelsAndWaits(t *testing.T) {
	pool := NewJobPool(1)

	started := make(chan struct{})
	var finished atomic.Bool

	runningErr := make(chan error, 1)
	go func() {
		runningErr <- pool.Do(context.Background(), func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			time.Sleep(20 * time.Millisecond)
			finished.Store(true)
			return ctx.Err()
		})
	}()
	<-started

	waitingErr := make(chan error, 1)
	go func() {
		waitingErr <- pool.Do(context.Background(), func(ctx context.Context) error {
			return nil
		})
	}()
	time.Sleep(10 * time.Millisecond)

	pool.Close()

	// Close must wait for the running handler to finish.
	assert.True(t, finished.Load())
	assert.ErrorIs(t, <-runningErr, ErrJobPoolClosed)
	assert.ErrorIs(t, <-waitingErr, ErrJobPoolClosed)

	// Subsequent calls fail immediately with ErrJobPoolClosed.
	err := pool.Do(context.Background(), func(ctx context.Context) error {
		return nil
	})
	assert.ErrorIs(t, err, ErrJobPoolClosed)
}
