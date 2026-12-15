package util

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

var (
	ErrJobPoolClosed = errors.New("job pool closed")
)

type JobPool struct {
	maxWorkers int
	poolCtx    context.Context
	cancel     context.CancelFunc

	wgMutex sync.RWMutex // with this no jobs can be added when we cancel
	wg      sync.WaitGroup
	sem     *semaphore.Weighted // for worker limiting
}

func NewJobPool(maxWorkers int) *JobPool {
	if maxWorkers <= 0 {
		maxWorkers = 1
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &JobPool{
		maxWorkers: maxWorkers,
		poolCtx:    ctx,
		cancel:     cancel,
		sem:        semaphore.NewWeighted(int64(maxWorkers)),
	}
}

// Do submits a new job into the job pool. ErrJobPoolClosed is returned if the job pool is closed while this is going on. This method blocks till the handler is done.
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

	j.wgMutex.RLock()
	if j.poolCtx.Err() != nil {
		j.wgMutex.RUnlock()
		return ErrJobPoolClosed
	}
	j.wg.Add(1)
	j.wgMutex.RUnlock()
	defer j.wg.Done()

	err := handler(jobCtx)
	if j.poolCtx.Err() != nil {
		return ErrJobPoolClosed
	}
	return err
}

// DoAll runs handlers concurrently across at most maxWorkers goroutines, returning the first error encountered and canceling remaining work.
func (j *JobPool) DoAll(ctx context.Context, handlers []func(ctx context.Context) error) error {
	if len(handlers) == 0 {
		return nil
	}
	if len(handlers) == 1 {
		return j.Do(ctx, handlers[0])
	}

	g, gctx := errgroup.WithContext(ctx)
	var next atomic.Int64

	workers := min(len(handlers), j.maxWorkers)
	for range workers {
		g.Go(func() error {
			for {
				idx := int(next.Add(1) - 1)
				if idx >= len(handlers) {
					return nil
				}
				if err := j.Do(gctx, handlers[idx]); err != nil {
					return err
				}
			}
		})
	}
	return g.Wait()
}

// Close closes the job pool and cancels any running jobs.
func (j *JobPool) Close() {
	j.cancel()
	j.wgMutex.Lock()
	j.wg.Wait()
	j.wgMutex.Unlock()
}
