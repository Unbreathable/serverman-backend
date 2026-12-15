package util

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBatcher_Do(t *testing.T) {
	tests := []struct {
		name      string
		timeout   time.Duration
		maxAmount int
		inputs    []int
		check     func(t *testing.T, out []BatchOutput[int], calls int32, elapsed time.Duration)
	}{
		{
			name:      "timer flush",
			timeout:   30 * time.Millisecond,
			maxAmount: 5,
			inputs:    []int{1, 2},
			check: func(t *testing.T, out []BatchOutput[int], calls int32, _ time.Duration) {
				require.Len(t, out, 1)
				assert.NoError(t, out[0].Error)
				assert.Equal(t, []int{1, 2}, out[0].Inputs)
				assert.Equal(t, int32(1), calls)
			},
		},
		{
			name:      "exact max amount flushes immediately",
			timeout:   5 * time.Second,
			maxAmount: 3,
			inputs:    []int{1, 2, 3},
			check: func(t *testing.T, out []BatchOutput[int], calls int32, elapsed time.Duration) {
				require.Len(t, out, 1)
				assert.NoError(t, out[0].Error)
				assert.Equal(t, []int{1, 2, 3}, out[0].Inputs)
				assert.Equal(t, int32(1), calls)
				assert.Less(t, elapsed, time.Second)
			},
		},
		{
			name:      "nil inputs",
			timeout:   20 * time.Millisecond,
			maxAmount: 5,
			inputs:    nil,
			check: func(t *testing.T, out []BatchOutput[int], calls int32, _ time.Duration) {
				assert.Empty(t, out)
				assert.Zero(t, calls)
			},
		},
		{
			name:      "empty slice inputs",
			timeout:   20 * time.Millisecond,
			maxAmount: 5,
			inputs:    []int{},
			check: func(t *testing.T, out []BatchOutput[int], calls int32, _ time.Duration) {
				assert.Empty(t, out)
				assert.Zero(t, calls)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			b := NewBatcher(tc.timeout, tc.maxAmount, func(ctx context.Context, inputs []int) error {
				calls.Add(1)
				return nil
			})
			defer b.Close()

			start := time.Now()
			out := b.Do(tc.inputs)
			tc.check(t, out, calls.Load(), time.Since(start))
		})
	}
}

func TestBatcher_Errors(t *testing.T) {
	errBoom := errors.New("boom")

	tests := []struct {
		name      string
		timeout   time.Duration
		maxAmount int
		inputs    []int
		handler   func(ctx context.Context, inputs []int) error
		check     func(t *testing.T, out []BatchOutput[int])
	}{
		{
			name:      "multi-batch split merges successes and separates failures",
			timeout:   30 * time.Millisecond,
			maxAmount: 2,
			inputs:    []int{1, 2, 3, 4, 5},
			handler: func(ctx context.Context, inputs []int) error {
				if slices.Contains(inputs, 3) {
					return errBoom
				}
				return nil
			},
			check: func(t *testing.T, out []BatchOutput[int]) {
				require.Len(t, out, 2)

				// Successful batches ([1, 2] and [5]) are merged into the first BatchOutput
				assert.NoError(t, out[0].Error)
				assert.ElementsMatch(t, []int{1, 2, 5}, out[0].Inputs)

				// Failed batch ([3, 4]) is returned separately
				assert.ErrorIs(t, out[1].Error, errBoom)
				assert.Equal(t, []int{3, 4}, out[1].Inputs)
			},
		},
		{
			name:      "all errors omits empty success output",
			timeout:   20 * time.Millisecond,
			maxAmount: 2,
			inputs:    []int{1, 2, 3},
			handler: func(ctx context.Context, inputs []int) error {
				return errBoom
			},
			check: func(t *testing.T, out []BatchOutput[int]) {
				require.Len(t, out, 2)
				for _, o := range out {
					assert.ErrorIs(t, o.Error, errBoom)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := NewBatcher(tc.timeout, tc.maxAmount, tc.handler)
			defer b.Close()

			tc.check(t, b.Do(tc.inputs))
		})
	}
}

func TestBatcher_ConcurrentDoCoalescing(t *testing.T) {
	var mu sync.Mutex
	var processed []int

	b := NewBatcher(25*time.Millisecond, 4, func(ctx context.Context, inputs []int) error {
		assert.LessOrEqual(t, len(inputs), 4)
		mu.Lock()
		processed = append(processed, inputs...)
		mu.Unlock()
		return nil
	})
	defer b.Close()

	const workers = 20
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			out := b.Do([]int{i})
			require.Len(t, out, 1)
			assert.NoError(t, out[0].Error)
			assert.Equal(t, []int{i}, out[0].Inputs)
		})
	}
	wg.Wait()

	expected := make([]int, workers)
	for i := range workers {
		expected[i] = i
	}
	assert.ElementsMatch(t, expected, processed)
}

func TestBatcher_FlushAndConcurrentDo(t *testing.T) {
	var processed atomic.Int32
	b := NewBatcher(5*time.Second, 10, func(ctx context.Context, inputs []int) error {
		time.Sleep(10 * time.Millisecond)
		processed.Add(int32(len(inputs)))
		return nil
	})
	defer b.Close()

	var wg sync.WaitGroup
	for i := range 15 {
		wg.Go(func() {
			out := b.Do([]int{i})
			require.Len(t, out, 1)
			assert.NoError(t, out[0].Error)
		})
	}

	// Concurrent Flush calls while Do is running should not panic or deadlock
	for range 5 {
		time.Sleep(5 * time.Millisecond)
		b.Flush()
	}

	wg.Wait()
	b.Flush()
	assert.Equal(t, int32(15), processed.Load())
}

func TestBatcher_CloseCancelsQueuedAndRunning(t *testing.T) {
	runningStarted := make(chan struct{})
	var runningCanceled atomic.Bool

	b := NewBatcher(5*time.Second, 2, func(ctx context.Context, inputs []int) error {
		close(runningStarted)
		<-ctx.Done()
		runningCanceled.Store(true)
		return ctx.Err()
	})

	// Trigger an in-flight batch (fills maxAmount=2)
	runningOutCh := make(chan []BatchOutput[int], 1)
	go func() {
		runningOutCh <- b.Do([]int{1, 2})
	}()
	<-runningStarted

	// Queue a partial batch that will wait on the 5s timer
	queuedOutCh := make(chan []BatchOutput[int], 1)
	go func() {
		queuedOutCh <- b.Do([]int{3})
	}()
	time.Sleep(20 * time.Millisecond)

	// Close should cancel the running batch and fail the queued batch immediately
	b.Close()

	assert.True(t, runningCanceled.Load())

	runningOut := <-runningOutCh
	require.Len(t, runningOut, 1)
	assert.ErrorIs(t, runningOut[0].Error, context.Canceled)

	queuedOut := <-queuedOutCh
	require.Len(t, queuedOut, 1)
	assert.ErrorIs(t, queuedOut[0].Error, ErrBatcherClosed)
	assert.Equal(t, []int{3}, queuedOut[0].Inputs)

	// Subsequent Do after Close returns ErrBatcherClosed immediately
	afterClose := b.Do([]int{4, 5})
	require.Len(t, afterClose, 1)
	assert.ErrorIs(t, afterClose[0].Error, ErrBatcherClosed)
	assert.Equal(t, []int{4, 5}, afterClose[0].Inputs)
}
