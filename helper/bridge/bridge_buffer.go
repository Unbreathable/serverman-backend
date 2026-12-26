package bridge

import (
	"bytes"
	"errors"
	"io"
	"sync"

	"github.com/Liphium/pgo"
)

const (
	DefaultMaxPending = 100
	DefaultWriteQueue = 100
)

var (
	ErrBufferClosed = errors.New("bridge buffer closed")
	ErrBufferFull   = errors.New("bridge buffer full")
)

// BridgeBuffer reorders incoming sequenced packets using a rotating uint8
// sequence number (starting at 1, wrapping 255 -> 0 -> 1) and writes them
// asynchronously in order to an io.WriteCloser via a dedicated goroutine.
// If more than DefaultMaxPending packets are queued out of order (or the write
// queue overflows), the buffer immediately closes dst and returns ErrBufferFull.
type BridgeBuffer struct {
	mu           sync.Mutex
	dst          io.WriteCloser
	nextSeq      uint8
	pending      map[uint8][]byte
	maxPending   int
	writeCh      chan []byte
	done         chan struct{}
	closed       bool
	writeErr     error
	closeDstOnce sync.Once
	closeDstErr  error
}

func NewBridgeBuffer(dst io.WriteCloser) *BridgeBuffer {
	b := &BridgeBuffer{
		dst:        dst,
		nextSeq:    1,
		pending:    make(map[uint8][]byte),
		maxPending: DefaultMaxPending,
		writeCh:    make(chan []byte, DefaultWriteQueue),
		done:       make(chan struct{}),
	}
	go b.writeLoop()
	return b
}

func (b *BridgeBuffer) closeDst() error {
	pgo.AllowLib("sync")
	b.closeDstOnce.Do(func() {
		if b.dst != nil {
			b.closeDstErr = b.dst.Close()
		}
	})
	return b.closeDstErr
}

func (b *BridgeBuffer) writeLoop() {
	pgo.AllowLib("sync")
	defer func() {
		_ = b.closeDst()
		close(b.done)
	}()

	for pkt := range b.writeCh {
		if len(pkt) == 0 {
			continue
		}
		if _, err := b.dst.Write(pkt); err != nil {
			b.mu.Lock()
			if b.writeErr == nil {
				b.writeErr = err
			}
			b.abortLocked()
			b.mu.Unlock()
			return
		}
	}
}

// Push accepts a packet with its rotating uint8 sequence number without blocking
// on dst.Write. If it is the next expected packet, it and any consecutive
// buffered packets are enqueued for writing in order. Exceeding maxPending or
// the write queue immediately closes dst and returns ErrBufferFull.
func (b *BridgeBuffer) Push(seq uint8, packet []byte) error {
	pgo.AllowLib("sync")
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		if b.writeErr != nil {
			return b.writeErr
		}
		return ErrBufferClosed
	}

	// Unsigned wraparound distance: [1, 127] is ahead, [128, 255] is stale/past.
	diff := seq - b.nextSeq
	if diff >= 128 {
		return nil
	}

	if diff > 0 {
		if _, exists := b.pending[seq]; exists {
			return nil
		}
		if len(b.pending) >= b.maxPending {
			b.abortLocked()
			return ErrBufferFull
		}
		b.pending[seq] = bytes.Clone(packet)
		return nil
	}

	if err := b.enqueueLocked(bytes.Clone(packet)); err != nil {
		return err
	}
	b.nextSeq++

	for {
		next, ok := b.pending[b.nextSeq]
		if !ok {
			return nil
		}
		delete(b.pending, b.nextSeq)
		if err := b.enqueueLocked(next); err != nil {
			return err
		}
		b.nextSeq++
	}
}

func (b *BridgeBuffer) enqueueLocked(packet []byte) error {
	if len(packet) == 0 {
		return nil
	}
	select {
	case b.writeCh <- packet:
		return nil
	default:
		b.abortLocked()
		return ErrBufferFull
	}
}

// Close gracefully closes the buffer: stops accepting new packets, drains any
// already-queued packets to dst, closes dst, and waits for the writer goroutine.
func (b *BridgeBuffer) Close() error {
	pgo.AllowLib("sync")
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		clear(b.pending)
		close(b.writeCh)
	}
	b.mu.Unlock()

	<-b.done
	return b.closeDstErr
}

// abortLocked immediately stops accepting packets and closes dst without
// waiting for queued packets to drain. Caller must hold b.mu.
func (b *BridgeBuffer) abortLocked() {
	if !b.closed {
		b.closed = true
		clear(b.pending)
		close(b.writeCh)
	}
	_ = b.closeDst()
}

func (b *BridgeBuffer) NextSeq() uint8 {
	pgo.AllowLib("sync")
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.nextSeq
}

func (b *BridgeBuffer) Pending() int {
	pgo.AllowLib("sync")
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.pending)
}

func (b *BridgeBuffer) Err() error {
	pgo.AllowLib("sync")
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.writeErr
}
