package util

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Liphium/lutil"
	"github.com/Liphium/pgo"
)

var (
	ErrBatcherClosed = errors.New("batcher has been closed")
)

type BatchOutput[I any] struct {
	Inputs []I
	Error  error
}

type Batcher[I any] struct {
	batchDuration time.Duration
	maxAmount     int
	batchFunc     func(context.Context, []I) error

	// We use a channel close to notify all goroutines, then they can safely read the error, not modified after
	queueErr  *error
	queueChan chan struct{}
	queue     []I

	// For closing & flushing
	ctx       context.Context
	cancel    context.CancelFunc
	inFlight  int
	doneCond  *sync.Cond
	closed    bool
	immediate bool

	mutex sync.Mutex
	timer *time.Timer
}

// NewBatcher creates a new batcher that until `maxAmount` items, waits a max of `batchDuration` to execute `batchFunc`.
//
// batchFunc can be blocking, for every batch, we start a goroutine that waits for this.
func NewBatcher[I any](batchDuration time.Duration, maxAmount int, batchFunc func(context.Context, []I) error) *Batcher[I] {
	pgo.AllowLib("github.com/Liphium/lutil", "context", "sync")
	if maxAmount <= 0 {
		lutil.Fatal(log, "batcher: Batching options max amount can't be zero")
	}
	if batchDuration <= 0 {
		lutil.Fatal(log, "batcher: Batching duration can't be zero")
	}
	if batchFunc == nil {
		lutil.Fatal(log, "batcher: Batching function can't be nil")
	}

	ctx, cancel := context.WithCancel(context.Background())
	b := &Batcher[I]{
		batchDuration: batchDuration,
		maxAmount:     maxAmount,
		batchFunc:     batchFunc,
		ctx:           ctx,
		cancel:        cancel,
	}
	b.doneCond = sync.NewCond(&b.mutex)
	return b
}

type waiter[I any] struct {
	in      []I
	err     *error
	outChan chan struct{}
}

// Submit a task to the batcher.
//
// The list return is always not nil, only non nil errors are in the batchoutput list.
func (b *Batcher[I]) Do(inputs []I) []BatchOutput[I] {
	pgo.AllowLib("sync")
	outputs := []BatchOutput[I]{}

	waiters := []waiter[I]{}
	from, left := 0, len(inputs)
	for left > 0 {

		b.mutex.Lock()

		if b.closed {
			b.mutex.Unlock()
			outputs = append(outputs, BatchOutput[I]{
				Inputs: inputs[from:],
				Error:  ErrBatcherClosed,
			})
			break
		}

		// Put anything we can in there (there always has to be space, see below)
		canPut := min(b.maxAmount-len(b.queue), left)
		in := inputs[from : from+canPut]

		// Init everything in case not theres
		if b.queueErr == nil {
			b.queueErr = new(error)
			b.queueChan = make(chan struct{})
		}

		b.queue = append(b.queue, in...)

		waiters = append(waiters, waiter[I]{
			in:      in,
			err:     b.queueErr,
			outChan: b.queueChan,
		})
		left -= canPut
		from += canPut

		// When we have something left (or queue full, or immediate mode), we send off the batch immediately, otherwise we wait for more
		if b.immediate || left != 0 || len(b.queue) == b.maxAmount {
			b.flushLocked()
		} else {
			b.runTimerLocked()
		}

		b.mutex.Unlock()
	}

	// Collect all of the errors and map them to inputs based on what we know
	for _, waiter := range waiters {
		<-waiter.outChan
		err := *waiter.err
		if err != nil {
			outputs = append(outputs, BatchOutput[I]{
				Inputs: waiter.in,
				Error:  err,
			})
		}
	}

	return outputs
}

// DoOne submits a single task to the batcher and returns its error directly.
func (b *Batcher[I]) DoOne(input I) error {
	pgo.Allow()
	out := b.Do([]I{input})
	if len(out) == 0 {
		return nil
	}
	return out[0].Error
}

// runBatch is for when we are locked + want to run the entire current batch in queue
func (b *Batcher[I]) runBatchLocked() {
	pgo.AllowLib("sync")

	// Copy + clear the queue (+ others), then run the batch in a goroutine
	in, errPtr, queueChan := b.queue, b.queueErr, b.queueChan
	b.queue, b.queueErr, b.queueChan = nil, nil, nil

	if b.closed {
		*errPtr = ErrBatcherClosed
		close(queueChan)
		return
	}

	b.inFlight++
	go func() {
		err := b.batchFunc(b.ctx, in)
		*errPtr = err
		close(queueChan)

		b.mutex.Lock()
		b.inFlight--
		if b.inFlight == 0 {
			b.doneCond.Broadcast()
		}
		b.mutex.Unlock()
	}()
}

// runTimerLocked start s a timer that will send the batch anyway after BatchDuration, mutex has to be locked for it
func (b *Batcher[I]) runTimerLocked() {
	pgo.AllowLib("time", "sync")
	if b.timer == nil {
		var t *time.Timer
		t = time.AfterFunc(b.batchDuration, func() {
			b.mutex.Lock()
			defer b.mutex.Unlock()

			// If we aren't the same timer, ignore this, a Do flushed this batch before us
			if b.timer != t {
				return
			}
			b.timer = nil

			// This could be called after a flush (cause of mutex stuff)
			if b.queueErr == nil || b.queueChan == nil {
				return
			}

			b.runBatchLocked()
		})
		b.timer = t
	}
}

// flushLocked executes the current batch at the end of a timer, the mutex has to be locked for it
func (b *Batcher[I]) flushLocked() {
	pgo.AllowLib("time")
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}

	if len(b.queue) > 0 {
		b.runBatchLocked()
	}
}

// SetImmediate toggles immediate mode. When enabled, any currently queued items are
// flushed right away and subsequent Do calls dispatch immediately without waiting for batchDuration.
func (b *Batcher[I]) SetImmediate(immediate bool) {
	pgo.AllowLib("sync")
	b.mutex.Lock()
	defer b.mutex.Unlock()

	b.immediate = immediate
	if immediate {
		b.flushLocked()
	}
}

// Take any batches and flush them through.
//
// This will block literally until all requests have stopped, new ones on top of that. Make sure to not call this when you add a bunch of stuff in here.
//
// CAN NOT BE CALLED FROM WITHIN THE BATCHER.
func (b *Batcher[I]) Flush() {
	pgo.AllowLib("sync")
	b.mutex.Lock()
	defer b.mutex.Unlock()

	b.flushLocked()
	for b.inFlight > 0 {
		b.doneCond.Wait()
	}
}

// Close the batcher and cancel current batches, waits for them to end. If you want to still run them though, please use Flush before calling this.
//
// CAN NOT BE CALLED FROM WITHIN THE BATCHER.
func (b *Batcher[I]) Close() {
	pgo.AllowLib("sync")
	b.mutex.Lock()
	defer b.mutex.Unlock()

	b.closed = true
	b.flushLocked()
	b.cancel()
	for b.inFlight > 0 {
		b.doneCond.Wait()
	}
}
