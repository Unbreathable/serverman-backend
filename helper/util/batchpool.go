package util

import (
	"context"
	"errors"
	"sync"
	"time"
)

var ErrPoolClosed = errors.New("batch pool closed")

// BatchPoolConfig configures a BatchPool.
type BatchPoolConfig[T any] struct {
	Workers     int
	MaxBatch    int
	BatchWindow time.Duration
	RunSingle   func(ctx context.Context, item T) error
	RunBatch    func(ctx context.Context, items []T) []error
}

type poolCall[T any] struct {
	item T
	done chan struct{}
	err  error
}

type poolJob[T any] struct {
	single *poolCall[T]
	batch  []*poolCall[T]
}

// BatchPool runs a fixed pool of workers that process single items immediately
// and coalesce batchable items over a time window (or immediately in SubmitAll).
type BatchPool[T any] struct {
	cfg       BatchPoolConfig[T]
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once

	mu      sync.Mutex
	wake    *sync.Cond
	closed  bool
	active  int
	pending []*poolCall[T]
	queue   []poolJob[T]
	timer   *time.Timer
}

// NewBatchPool starts a BatchPool with cfg.Workers background goroutines.
func NewBatchPool[T any](cfg BatchPoolConfig[T]) *BatchPool[T] {
	if cfg.Workers <= 0 {
		cfg.Workers = 1
	}
	if cfg.MaxBatch <= 0 {
		cfg.MaxBatch = 1
	}

	ctx, cancel := context.WithCancel(context.Background())
	p := &BatchPool[T]{
		cfg:    cfg,
		ctx:    ctx,
		cancel: cancel,
	}
	p.wake = sync.NewCond(&p.mu)

	for range cfg.Workers {
		p.wg.Add(1)
		go p.worker()
	}
	return p
}

// Submit enqueues one item. If single is true it runs via RunSingle; otherwise
// it is coalesced over BatchWindow into RunBatch.
func (p *BatchPool[T]) Submit(ctx context.Context, item T, single bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ErrPoolClosed
	}

	call := &poolCall[T]{item: item, done: make(chan struct{})}
	if single {
		p.queue = append(p.queue, poolJob[T]{single: call})
		p.wake.Signal()
	} else {
		p.pending = append(p.pending, call)
		if len(p.pending) >= p.cfg.MaxBatch {
			p.flushLocked()
		} else if p.timer == nil {
			p.timer = time.AfterFunc(p.cfg.BatchWindow, func() {
				p.mu.Lock()
				p.flushLocked()
				p.mu.Unlock()
			})
		}
	}
	p.mu.Unlock()

	select {
	case <-call.done:
		return call.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// SubmitAll groups batchable items immediately into MaxBatch chunks and dispatches
// single items directly, returning the first error encountered.
func (p *BatchPool[T]) SubmitAll(ctx context.Context, items []T, isSingle func(T) bool) error {
	if len(items) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ErrPoolClosed
	}

	calls := make([]*poolCall[T], 0, len(items))
	var batch []*poolCall[T]
	for _, item := range items {
		call := &poolCall[T]{item: item, done: make(chan struct{})}
		calls = append(calls, call)
		if isSingle != nil && isSingle(item) {
			p.queue = append(p.queue, poolJob[T]{single: call})
			p.wake.Signal()
			continue
		}
		batch = append(batch, call)
		if len(batch) >= p.cfg.MaxBatch {
			p.queue = append(p.queue, poolJob[T]{batch: batch})
			p.wake.Signal()
			batch = nil
		}
	}
	if len(batch) > 0 {
		p.queue = append(p.queue, poolJob[T]{batch: batch})
		p.wake.Signal()
	}
	p.mu.Unlock()

	var firstErr error
	for _, call := range calls {
		select {
		case <-call.done:
			if call.err != nil && firstErr == nil {
				firstErr = call.err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return firstErr
}

// Flush immediately dispatches any pending coalesced batch and waits until all
// queued and in-flight jobs finish (or ctx is canceled).
func (p *BatchPool[T]) Flush(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		p.mu.Lock()
		p.flushLocked()
		for !p.closed && (len(p.pending) > 0 || len(p.queue) > 0 || p.active > 0) {
			p.wake.Wait()
		}
		p.mu.Unlock()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close cancels in-flight work, fails queued items, and waits for all workers to exit.
func (p *BatchPool[T]) Close() {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		if p.timer != nil {
			p.timer.Stop()
			p.timer = nil
		}
		for _, call := range p.pending {
			call.err = ErrPoolClosed
			close(call.done)
		}
		p.pending = nil
		for _, job := range p.queue {
			if job.single != nil {
				job.single.err = ErrPoolClosed
				close(job.single.done)
			}
			for _, call := range job.batch {
				call.err = ErrPoolClosed
				close(call.done)
			}
		}
		p.queue = nil
		p.wake.Broadcast()
		p.mu.Unlock()

		p.cancel()
		p.wg.Wait()
	})
}

func (p *BatchPool[T]) flushLocked() {
	if p.timer != nil {
		p.timer.Stop()
		p.timer = nil
	}
	if len(p.pending) == 0 {
		return
	}
	p.queue = append(p.queue, poolJob[T]{batch: p.pending})
	p.pending = nil
	p.wake.Broadcast()
}

func (p *BatchPool[T]) worker() {
	defer p.wg.Done()

	for {
		p.mu.Lock()
		for len(p.queue) == 0 && !p.closed {
			p.wake.Wait()
		}
		if p.closed {
			p.mu.Unlock()
			return
		}
		job := p.queue[0]
		clear(p.queue[:1])
		p.queue = p.queue[1:]
		if len(p.queue) == 0 {
			p.queue = nil
		}
		p.active++
		p.mu.Unlock()

		if job.single != nil {
			job.single.err = p.cfg.RunSingle(p.ctx, job.single.item)
			close(job.single.done)
		} else if len(job.batch) > 0 {
			items := make([]T, len(job.batch))
			for i, call := range job.batch {
				items[i] = call.item
			}
			errs := p.cfg.RunBatch(p.ctx, items)
			for i, call := range job.batch {
				if i < len(errs) {
					call.err = errs[i]
				}
				close(call.done)
			}
		}

		p.mu.Lock()
		p.active--
		if p.active == 0 && len(p.queue) == 0 && len(p.pending) == 0 {
			p.wake.Broadcast()
		}
		p.mu.Unlock()
	}
}
