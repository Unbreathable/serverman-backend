package bridge

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockWriteCloser struct {
	mu       sync.Mutex
	buf      bytes.Buffer
	closed   bool
	closeCnt int
	writeErr error
	closeErr error
}

func (m *mockWriteCloser) Write(p []byte) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.writeErr != nil {
		return 0, m.writeErr
	}
	return m.buf.Write(p)
}

func (m *mockWriteCloser) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	m.closeCnt++
	return m.closeErr
}

func (m *mockWriteCloser) String() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.buf.String()
}

func (m *mockWriteCloser) isClosed() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.closed
}

func (m *mockWriteCloser) closeCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.closeCnt
}

func TestBridgeBuffer_InOrder(t *testing.T) {
	dst := &mockWriteCloser{}
	buf := NewBridgeBuffer(dst)

	require.NoError(t, buf.Push(1, []byte("hello ")))
	require.NoError(t, buf.Push(2, []byte("world")))
	require.NoError(t, buf.Push(3, []byte("!")))
	require.NoError(t, buf.Close())

	assert.Equal(t, "hello world!", dst.String())
	assert.Equal(t, uint8(4), buf.NextSeq())
	assert.Equal(t, 0, buf.Pending())
}

func TestBridgeBuffer_OutOfOrder(t *testing.T) {
	dst := &mockWriteCloser{}
	buf := NewBridgeBuffer(dst)

	require.NoError(t, buf.Push(3, []byte("C")))
	require.NoError(t, buf.Push(2, []byte("B")))
	assert.Equal(t, "", dst.String())
	assert.Equal(t, 2, buf.Pending())

	require.NoError(t, buf.Push(1, []byte("A")))
	require.NoError(t, buf.Close())

	assert.Equal(t, "ABC", dst.String())
	assert.Equal(t, uint8(4), buf.NextSeq())
	assert.Equal(t, 0, buf.Pending())
}

func TestBridgeBuffer_Wraparound(t *testing.T) {
	dst := &mockWriteCloser{}
	buf := NewBridgeBuffer(dst)

	// Advance nextSeq to 254.
	for i := 1; i <= 253; i++ {
		require.NoError(t, buf.Push(uint8(i), nil))
	}
	assert.Equal(t, uint8(254), buf.NextSeq())

	// Push out-of-order across the 255 -> 0 -> 1 boundary.
	require.NoError(t, buf.Push(1, []byte("D")))
	require.NoError(t, buf.Push(0, []byte("C")))
	require.NoError(t, buf.Push(255, []byte("B")))
	assert.Equal(t, "", dst.String())
	assert.Equal(t, 3, buf.Pending())

	require.NoError(t, buf.Push(254, []byte("A")))
	require.NoError(t, buf.Close())

	assert.Equal(t, "ABCD", dst.String())
	assert.Equal(t, uint8(2), buf.NextSeq())
	assert.Equal(t, 0, buf.Pending())
}

func TestBridgeBuffer_DuplicatesAndStaleIgnored(t *testing.T) {
	dst := &mockWriteCloser{}
	buf := NewBridgeBuffer(dst)

	require.NoError(t, buf.Push(0, []byte("stale-0")))
	require.NoError(t, buf.Push(255, []byte("stale-255")))
	require.NoError(t, buf.Push(1, []byte("A")))
	require.NoError(t, buf.Push(1, []byte("A-dup")))
	require.NoError(t, buf.Push(3, []byte("C")))
	require.NoError(t, buf.Push(3, []byte("C-dup")))
	require.NoError(t, buf.Push(2, []byte("B")))
	require.NoError(t, buf.Close())

	assert.Equal(t, "ABC", dst.String())
	assert.Equal(t, uint8(4), buf.NextSeq())
	assert.Equal(t, 0, buf.Pending())
}

func TestBridgeBuffer_ClonesPayloads(t *testing.T) {
	dst := &mockWriteCloser{}
	buf := NewBridgeBuffer(dst)

	p2 := []byte("second")
	require.NoError(t, buf.Push(2, p2))
	copy(p2, "XXXXXX")

	p1 := []byte("first-")
	require.NoError(t, buf.Push(1, p1))
	copy(p1, "YYYYYY")

	require.NoError(t, buf.Close())
	assert.Equal(t, "first-second", dst.String())
}

func TestBridgeBuffer_ExceedsMaxPendingClosesConn(t *testing.T) {
	dst := &mockWriteCloser{}
	buf := NewBridgeBuffer(dst)

	// Queue DefaultMaxPending out-of-order packets (seqs 2..DefaultMaxPending+1).
	for i := range DefaultMaxPending {
		require.NoError(t, buf.Push(uint8(2+i), []byte("x")))
	}
	assert.Equal(t, DefaultMaxPending, buf.Pending())
	assert.False(t, dst.isClosed())

	// Next queued packet triggers close and ErrBufferFull.
	err := buf.Push(uint8(2+DefaultMaxPending), []byte("overflow"))
	require.ErrorIs(t, err, ErrBufferFull)
	assert.True(t, dst.isClosed())
	assert.Equal(t, 1, dst.closeCount())
	assert.Equal(t, 0, buf.Pending())

	// Subsequent pushes see ErrBufferClosed.
	require.ErrorIs(t, buf.Push(1, []byte("A")), ErrBufferClosed)
}

func TestBridgeBuffer_WriteError(t *testing.T) {
	writeErr := errors.New("broken pipe")
	dst := &mockWriteCloser{writeErr: writeErr}
	buf := NewBridgeBuffer(dst)

	require.NoError(t, buf.Push(1, []byte("A")))
	require.Eventually(t, func() bool {
		return dst.isClosed() && errors.Is(buf.Err(), writeErr)
	}, time.Second, time.Millisecond)

	err := buf.Push(2, []byte("B"))
	require.ErrorIs(t, err, writeErr)
}

func TestBridgeBuffer_Close(t *testing.T) {
	dst := &mockWriteCloser{}
	buf := NewBridgeBuffer(dst)

	require.NoError(t, buf.Push(2, []byte("B")))
	assert.Equal(t, 1, buf.Pending())

	require.NoError(t, buf.Close())
	assert.True(t, dst.isClosed())
	assert.Equal(t, 1, dst.closeCount())
	assert.Equal(t, 0, buf.Pending())

	// Repeated Close is idempotent.
	require.NoError(t, buf.Close())
	assert.Equal(t, 1, dst.closeCount())

	require.ErrorIs(t, buf.Push(1, []byte("A")), ErrBufferClosed)
}

func TestBridgeBuffer_ConcurrentPush(t *testing.T) {
	dst := &mockWriteCloser{}
	const total = 20
	buf := NewBridgeBuffer(dst)

	var wg sync.WaitGroup
	for i := total; i >= 1; i-- {
		wg.Add(1)
		go func(seq int) {
			defer wg.Done()
			err := buf.Push(uint8(seq), []byte(fmt.Sprintf("%d,", seq)))
			require.NoError(t, err)
		}(i)
	}
	wg.Wait()
	require.NoError(t, buf.Close())

	var expected bytes.Buffer
	for i := 1; i <= total; i++ {
		fmt.Fprintf(&expected, "%d,", i)
	}
	assert.Equal(t, expected.String(), dst.String())
	assert.Equal(t, uint8(total+1), buf.NextSeq())
	assert.Equal(t, 0, buf.Pending())
}
