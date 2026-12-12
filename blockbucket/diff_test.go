package blockbucket

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zeebo/xxh3"
)

func TestCreatePatchAndApplyPatch(t *testing.T) {
	s := newTestStorage(t)

	oldData := make([]byte, 256<<10) // 256 KB
	_, err := rand.Read(oldData)
	require.NoError(t, err)

	newData := append([]byte(nil), oldData...)
	copy(newData[40000:40512], bytes.Repeat([]byte{0x42}, 512))
	newData = append(newData, []byte("updated tail")...)

	sum := xxh3.Hash128(newData).Bytes()
	expectedHash := hex.EncodeToString(sum[:])

	targetKey := CompleteBlobKey(FileObjectId("mods/test.jar"))
	patchKey := PatchBlobKey(FileObjectId("mods/test.jar"), expectedHash)

	_, err = s.Put(targetKey, bytes.NewReader(oldData))
	require.NoError(t, err)

	newFilePath := filepath.Join(t.TempDir(), "new.bytes")
	require.NoError(t, os.WriteFile(newFilePath, newData, 0o644))

	patchSize, err := CreatePatch(s, targetKey, newFilePath, patchKey)
	require.NoError(t, err)
	require.Greater(t, patchSize, int64(0))
	require.Less(t, patchSize, int64(len(newData)/10))

	patchedSize, err := ApplyPatch(s, targetKey, patchKey, expectedHash)
	require.NoError(t, err)
	require.Equal(t, int64(len(newData)), patchedSize)

	r, err := s.Get(targetKey)
	require.NoError(t, err)
	defer r.Close()

	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, newData, got)
}

func BenchmarkDiffAndPatch(b *testing.B) {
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

	maxSize := sizes[len(sizes)-1].size
	baseData := make([]byte, maxSize)
	_, err := rand.Read(baseData)
	require.NoError(b, err)

	s := newTestStorage(b)
	tmpDir := b.TempDir()

	for _, tc := range sizes {
		oldData := baseData[:tc.size]
		newData := append([]byte(nil), oldData...)
		editLen := min(int64(512), tc.size/4)
		copy(newData[tc.size/2:tc.size/2+editLen], bytes.Repeat([]byte{0x42}, int(editLen)))

		sum := xxh3.Hash128(newData).Bytes()
		expectedHash := hex.EncodeToString(sum[:])

		targetKey := CompleteBlobKey(FileObjectId("bench/" + tc.name))
		patchKey := PatchBlobKey(FileObjectId("bench/"+tc.name), expectedHash)
		newFilePath := filepath.Join(tmpDir, tc.name+".bytes")
		require.NoError(b, os.WriteFile(newFilePath, newData, 0o644))

		require.NoError(b, s.db.DropAll())
		_, err := s.Put(targetKey, bytes.NewReader(oldData))
		require.NoError(b, err)

		b.Run("CreatePatch_"+tc.name, func(b *testing.B) {
			b.SetBytes(tc.size)
			b.ResetTimer()
			for b.Loop() {
				_, err := CreatePatch(s, targetKey, newFilePath, patchKey)
				require.NoError(b, err)
			}
		})

		_, err = CreatePatch(s, targetKey, newFilePath, patchKey)
		require.NoError(b, err)

		b.Run("ApplyPatch_"+tc.name, func(b *testing.B) {
			b.SetBytes(tc.size)
			b.ResetTimer()
			for b.Loop() {
				b.StopTimer()
				_, err := s.Put(targetKey, bytes.NewReader(oldData))
				require.NoError(b, err)
				b.StartTimer()
				_, err = ApplyPatch(s, targetKey, patchKey, expectedHash)
				require.NoError(b, err)
			}
		})
	}
}
