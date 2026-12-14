package util

import (
	"context"
	"errors"
	"sync"

	"golang.org/x/sync/semaphore"
)

var (
	ErrJobPoolClosed = errors.New("job pool closed")
)

type JobPool struct {
	poolCtx context.Context
	cancel  context.CancelFunc

	wgMutex sync.RWMutex // with this no jobs can be added when we cancel
	wg      sync.WaitGroup
	sem     *semaphore.Weighted // for worker limiting
}

func NewJobPool(maxWorkers int) *JobPool {
	ctx, cancel := context.WithCancel(context.Background())
	return &JobPool{
		poolCtx: ctx,
		cancel:  cancel,
		sem:     semaphore.NewWeighted(int64(maxWorkers)),
	}
}

// Do submits a new job into the job pool. ErrJobPoolClosed is returned if the job pool is closed while this is going on.
func (j *JobPool) Do(ctx context.Context, handler func(ctx context.Context) error) error {
	jobCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// If the pool stops, we also want to cancel the job
	stop := context.AfterFunc(j.poolCtx, func() {
		cancel()
	})
	defer stop()

	if err := j.sem.Acquire(jobCtx, 1); err != nil {
		if j.poolCtx.Err() != nil {
			return ErrJobPoolClosed
		}
		return err
	}
	defer j.sem.Release(1)

	doneChan := make(chan error, 1)
	j.wgMutex.RLock()
	if j.poolCtx.Err() != nil {
		j.wgMutex.RUnlock()
		return ErrJobPoolClosed
	}
	j.wg.Go(func() {
		doneChan <- handler(jobCtx)
	})
	j.wgMutex.RUnlock()

	select {
	case <-j.poolCtx.Done():
		return ErrJobPoolClosed
	case err := <-doneChan:
		return err
	}
}

// Close closes the job pool and cancels any running jobs.
func (j *JobPool) Close() {
	j.cancel()
	j.wgMutex.Lock()
	j.wg.Wait()
	j.wgMutex.Unlock()
}
