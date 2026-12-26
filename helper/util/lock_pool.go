package util

import (
	"hash/fnv"
	"maps"
	"slices"
	"sync"

	"github.com/Liphium/pgo"
)

type fifoLock struct {
	mu   sync.Mutex
	tail chan struct{}
}

func (l *fifoLock) lock() func() {
	pgo.AllowLib("sync")
	myDone := make(chan struct{})
	l.mu.Lock()
	prev := l.tail
	l.tail = myDone
	l.mu.Unlock()

	if prev != nil {
		<-prev
	}
	return func() { close(myDone) }
}

// LockPool provides striped, strictly FIFO per-key locking.
type LockPool[K ~string] struct {
	locks []fifoLock
}

// NewLockPool creates a LockPool with the given number of stripes (defaults to 1 if <= 0).
func NewLockPool[K ~string](stripes int) *LockPool[K] {
	if stripes <= 0 {
		stripes = 1
	}
	return &LockPool[K]{
		locks: make([]fifoLock, stripes),
	}
}

func (p *LockPool[K]) index(key K) int {
	pgo.AllowLib("hash/fnv")
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % uint32(len(p.locks)))
}

// Lock acquires the FIFO lock for key and returns an unlock function.
func (p *LockPool[K]) Lock(key K) func() {
	pgo.Allow()
	return p.locks[p.index(key)].lock()
}

// LockAll acquires the FIFO locks for all keys in deterministic stripe order
// (deduplicating colliding stripes) and returns a single unlock function.
func (p *LockPool[K]) LockAll(keys ...K) func() {
	pgo.Allow()
	if len(keys) == 0 {
		return func() {}
	}
	if len(keys) == 1 {
		return p.Lock(keys[0])
	}

	seen := make(map[int]struct{}, len(keys))
	for _, k := range keys {
		seen[p.index(k)] = struct{}{}
	}
	indices := slices.Sorted(maps.Keys(seen))

	unlocks := make([]func(), len(indices))
	for i, idx := range indices {
		unlocks[i] = p.locks[idx].lock()
	}

	return func() {
		for _, unlock := range slices.Backward(unlocks) {
			unlock()
		}
	}
}
