package blockbucket

import (
	"bytes"
	"crypto/rand"
	"io"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func newTestStorage(t testing.TB) *BadgerStorage {
	t.Helper()
	s, err := NewBadgerStorage(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, s.Close())
	})
	return s
}

func TestBadgerStorage_PutGetDelete(t *testing.T) {
	s := newTestStorage(t)

	t.Run("invalid_key", func(t *testing.T) {
		_, err := s.Put("bad\x00key", bytes.NewReader(nil))
		require.ErrorIs(t, err, ErrInvalidKey)
		_, err = s.Get("bad\x00key")
		require.ErrorIs(t, err, ErrInvalidKey)
		require.ErrorIs(t, s.Delete("bad\x00key"), ErrInvalidKey)
	})

	t.Run("missing_key", func(t *testing.T) {
		_, err := s.Get("missing")
		require.ErrorIs(t, err, badger.ErrKeyNotFound)
		require.NoError(t, s.Delete("missing"))
	})

	// Empty, small, exact chunk, and multi-chunk with partial tail
	multiChunk := make([]byte, 2*chunkSize+12345)
	_, err := rand.Read(multiChunk)
	require.NoError(t, err)

	cases := []struct {
		name string
		key  BlobKey
		data []byte
	}{
		{"empty", "empty", []byte{}},
		{"small", "files:mods/fabric-api.jar", []byte("hello badger storage")},
		{"exact_chunk", "exact", bytes.Repeat([]byte("a"), chunkSize)},
		{"multi_chunk", "multi", multiChunk},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			n, err := s.Put(tt.key, bytes.NewReader(tt.data))
			require.NoError(t, err)
			require.Equal(t, int64(len(tt.data)), n)

			r, err := s.Get(tt.key)
			require.NoError(t, err)
			got, err := io.ReadAll(r)
			require.NoError(t, err)
			require.NoError(t, r.Close())
			require.Equal(t, tt.data, got)

			require.NoError(t, s.Delete(tt.key))
			_, err = s.Get(tt.key)
			require.ErrorIs(t, err, badger.ErrKeyNotFound)
		})
	}
}

func TestBadgerStorage_OverwriteAndSnapshotIsolation(t *testing.T) {
	s := newTestStorage(t)

	v1 := make([]byte, chunkSize+4096)
	v2 := []byte("version 2 data")
	_, err := rand.Read(v1)
	require.NoError(t, err)

	_, err = s.Put("file", bytes.NewReader(v1))
	require.NoError(t, err)

	// Open reader on v1 and read a small prefix before overwriting
	r1, err := s.Get("file")
	require.NoError(t, err)
	defer r1.Close()

	prefix := make([]byte, 1024)
	_, err = io.ReadFull(r1, prefix)
	require.NoError(t, err)

	// Overwrite with v2 while r1 is still open
	_, err = s.Put("file", bytes.NewReader(v2))
	require.NoError(t, err)

	// Finish reading v1 — should still see the complete v1 snapshot
	rest, err := io.ReadAll(r1)
	require.NoError(t, err)
	require.Equal(t, v1, append(prefix, rest...))

	// New Get should see v2
	r2, err := s.Get("file")
	require.NoError(t, err)
	defer r2.Close()

	gotV2, err := io.ReadAll(r2)
	require.NoError(t, err)
	require.Equal(t, v2, gotV2)
}

func TestBadgerStorage_ReadAt(t *testing.T) {
	s := newTestStorage(t)

	data := make([]byte, 2*chunkSize+1024)
	_, err := rand.Read(data)
	require.NoError(t, err)
	_, err = s.Put("file", bytes.NewReader(data))
	require.NoError(t, err)

	r, err := s.Get("file")
	require.NoError(t, err)
	defer r.Close()

	require.Equal(t, int64(len(data)), r.Size())

	// Read across a 4 MB chunk boundary
	off := int64(chunkSize - 512)
	buf := make([]byte, 1024)
	n, err := r.ReadAt(buf, off)
	require.NoError(t, err)
	require.Equal(t, 1024, n)
	require.Equal(t, data[off:off+1024], buf)

	// Read past end returns partial bytes + io.EOF
	tailOff := int64(len(data) - 256)
	tailBuf := make([]byte, 512)
	n, err = r.ReadAt(tailBuf, tailOff)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 256, n)
	require.Equal(t, data[tailOff:], tailBuf[:n])
}

func TestBadgerStorage_GetStreamPutStream(t *testing.T) {
	src := newTestStorage(t)
	dst := newTestStorage(t)

	k1 := CompleteBlobKey(VirtualObjectId("chunk:0:0"))
	k2 := CompleteBlobKey(VirtualObjectId("chunk:0:1"))
	d1 := []byte("chunk zero data")
	d2 := make([]byte, chunkSize+512)
	_, err := rand.Read(d2)
	require.NoError(t, err)

	_, err = src.Put(k1, bytes.NewReader(d1))
	require.NoError(t, err)
	_, err = src.Put(k2, bytes.NewReader(d2))
	require.NoError(t, err)

	t.Run("roundtrip_skips_missing", func(t *testing.T) {
		var buf bytes.Buffer
		require.NoError(t, src.GetStream([]BlobKey{k1, "missing", k2}, &buf))
		results, err := dst.PutStream(&buf)
		require.NoError(t, err)
		require.Len(t, results, 2)
		require.Equal(t, k1, results[0].Key)
		require.Equal(t, int64(len(d1)), results[0].Size)
		require.NotEmpty(t, results[0].Hash)
		require.Equal(t, k2, results[1].Key)
		require.Equal(t, int64(len(d2)), results[1].Size)
		require.NotEmpty(t, results[1].Hash)

		for key, want := range map[BlobKey][]byte{k1: d1, k2: d2} {
			r, err := dst.Get(key)
			require.NoError(t, err)
			got, err := io.ReadAll(r)
			require.NoError(t, err)
			require.NoError(t, r.Close())
			require.Equal(t, want, got)
		}

		exists, err := dst.Exists("missing")
		require.NoError(t, err)
		require.False(t, exists)
	})

	t.Run("invalid_key", func(t *testing.T) {
		require.ErrorIs(t, src.GetStream([]BlobKey{k1, "bad\x00key"}, io.Discard), ErrInvalidKey)
	})
}

func BenchmarkBadgerStorage_GetStream(b *testing.B) {
	const (
		numKeys    = 400
		chunkBytes = 8 << 10 // 8 KB typical compressed MC chunk
	)

	s := newTestStorage(b)
	keys := make([]BlobKey, numKeys)
	payload := make([]byte, chunkBytes)
	for i := range numKeys {
		_, err := rand.Read(payload)
		require.NoError(b, err)
		keys[i] = CompleteBlobKey(VirtualObjectId("chunk:" + string(rune('a'+i/26)) + string(rune('a'+i%26))))
		_, err = s.Put(keys[i], bytes.NewReader(payload))
		require.NoError(b, err)
	}

	totalBytes := int64(numKeys * chunkBytes)

	b.Run("GetLoop_400x8KB", func(b *testing.B) {
		b.SetBytes(totalBytes)
		b.ResetTimer()
		for b.Loop() {
			for _, k := range keys {
				r, err := s.Get(k)
				require.NoError(b, err)
				_, err = io.Copy(io.Discard, r)
				require.NoError(b, err)
				require.NoError(b, r.Close())
			}
		}
	})

	b.Run("GetStream_400x8KB", func(b *testing.B) {
		b.SetBytes(totalBytes)
		b.ResetTimer()
		for b.Loop() {
			require.NoError(b, s.GetStream(keys, io.Discard))
		}
	})

	// Pre-encode one stream buffer for PutStream benchmark
	var streamBuf bytes.Buffer
	require.NoError(b, s.GetStream(keys, &streamBuf))
	streamBytes := streamBuf.Bytes()

	dst := newTestStorage(b)

	b.Run("PutLoop_400x8KB", func(b *testing.B) {
		b.SetBytes(totalBytes)
		b.ResetTimer()
		for b.Loop() {
			for _, k := range keys {
				_, err := dst.Put(k, bytes.NewReader(payload))
				require.NoError(b, err)
			}
		}
	})

	b.Run("PutStream_400x8KB", func(b *testing.B) {
		b.SetBytes(totalBytes)
		b.ResetTimer()
		for b.Loop() {
			_, err := dst.PutStream(bytes.NewReader(streamBytes))
			require.NoError(b, err)
		}
	})
}

func BenchmarkBadgerStorage_PutGet(b *testing.B) {
	sizes := []struct {
		name string
		size int64
	}{
		{"1KB", 1 << 10},
		{"256KB", 256 << 10},
		{"1MB", 1 << 20},
		{"2MB", 2 << 20},
		{"10MB", 10 << 20},
		{"80MB", 80 << 20},
	}

	// Generate one random buffer of the largest size and slice it per case
	maxSize := sizes[len(sizes)-1].size
	data := make([]byte, maxSize)
	_, err := rand.Read(data)
	require.NoError(b, err)

	s := newTestStorage(b)

	for _, tc := range sizes {
		payload := data[:tc.size]
		require.NoError(b, s.db.DropAll())

		b.Run("Put_"+tc.name, func(b *testing.B) {
			b.SetBytes(tc.size)
			b.ResetTimer()
			for b.Loop() {
				_, err := s.Put("bench", bytes.NewReader(payload))
				require.NoError(b, err)
			}
		})

		_, err := s.Put("bench", bytes.NewReader(payload))
		require.NoError(b, err)

		b.Run("Get_"+tc.name, func(b *testing.B) {
			b.SetBytes(tc.size)
			b.ResetTimer()
			for b.Loop() {
				r, err := s.Get("bench")
				require.NoError(b, err)
				_, err = io.Copy(io.Discard, r)
				require.NoError(b, err)
				require.NoError(b, r.Close())
			}
		})
	}
}
