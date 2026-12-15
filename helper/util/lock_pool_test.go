package util

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestLockPool_FIFOOrder(t *testing.T) {
	// Single stripe forces all acquisitions onto one FIFO queue.
	p := NewLockPool[string](1)

	unlockFirst := p.Lock("a")

	const waiters = 5
	order := make([]int, 0, waiters)
	var mu sync.Mutex
	var wg sync.WaitGroup

	for i := range waiters {
		enqueued := make(chan struct{})
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			close(enqueued)
			unlock := p.Lock("a")
			mu.Lock()
			order = append(order, id)
			mu.Unlock()
			unlock()
		}(i)
		<-enqueued
		// Give each goroutine time to enter Lock() before starting the next.
		time.Sleep(10 * time.Millisecond)
	}

	unlockFirst()
	wg.Wait()

	assert.Equal(t, []int{0, 1, 2, 3, 4}, order)
}

func TestLockPool_LockAllNoDeadlock(t *testing.T) {
	p := NewLockPool[string](16)

	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			unlock := p.LockAll("a", "b", "c", "a")
			time.Sleep(time.Millisecond)
			unlock()
		})
		wg.Go(func() {
			unlock := p.LockAll("c", "b", "a")
			time.Sleep(time.Millisecond)
			unlock()
		})
	}
	wg.Wait()

	// Empty LockAll is a no-op.
	p.LockAll()()
}
