package orchestrate

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUploader_BatchPutPatchDelete(t *testing.T) {
	serverDir := t.TempDir()
	serverStore, err := blockbucket.NewBadgerStorage(filepath.Join(serverDir, "objects"))
	require.NoError(t, err)
	defer func() { require.NoError(t, serverStore.Close()) }()
	serverVM, err := blockbucket.NewVersionManager(filepath.Join(serverDir, "versions.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, serverVM.Close()) }()

	clientDir := t.TempDir()
	clientStore, err := blockbucket.NewBadgerStorage(filepath.Join(clientDir, "objects"))
	require.NoError(t, err)
	defer func() { require.NoError(t, clientStore.Close()) }()
	clientVM, err := blockbucket.NewVersionManager(filepath.Join(clientDir, "versions.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, clientVM.Close()) }()

	var batchSetCalls, putCalls, patchCalls, deleteCalls atomic.Int32
	const expectedToken = "upload-secret"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !assert.Equal(t, expectedToken, r.Header.Get("Server-Token")) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		if r.Method == http.MethodPost && r.URL.Path == "/servers/s1/objects/batch_set" {
			batchSetCalls.Add(1)
			results, err := serverStore.PutStream(r.Body)
			if !assert.NoError(t, err) {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			items := make([]blockbucket.CreateBatchItem, len(results))
			for i, res := range results {
				objectId, ok := res.Key.CompleteObjectId()
				if !assert.True(t, ok) {
					http.Error(w, "invalid key", http.StatusBadRequest)
					return
				}
				items[i] = blockbucket.CreateBatchItem{
					ObjectId: objectId,
					Hash:     res.Hash,
					Size:     res.Size,
				}
			}
			versions, err := serverVM.CreateBatch(items)
			if !assert.NoError(t, err) {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			raw, err := (&blockbucket.BatchSetResponse{Versions: versions}).MarshalMsg(nil)
			if !assert.NoError(t, err) {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/msgpack")
			_, _ = w.Write(raw)
			return
		}

		objectId := blockbucket.ObjectId(strings.TrimPrefix(r.URL.Path, "/servers/s1/objects/"))
		switch r.Method {
		case http.MethodPut:
			putCalls.Add(1)
			hash := r.Header.Get("Object-Hash")
			size, err := serverStore.Put(blockbucket.CompleteBlobKey(objectId), blockbucket.NewHashVerifyReader(r.Body, hash))
			if !assert.NoError(t, err) {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			v, err := serverVM.Create(objectId, hash, size)
			if !assert.NoError(t, err) {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			raw, _ := v.MarshalMsg(nil)
			_, _ = w.Write(raw)

		case http.MethodPatch:
			patchCalls.Add(1)
			hash := r.Header.Get("Object-Hash")
			patchKey := blockbucket.PatchBlobKey(objectId, "p1")
			_, err := serverStore.Put(patchKey, r.Body)
			if !assert.NoError(t, err) {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			size, err := blockbucket.ApplyPatch(serverStore, blockbucket.CompleteBlobKey(objectId), patchKey, hash)
			if !assert.NoError(t, err) {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			v, err := serverVM.Update(objectId, "p1", hash, size)
			if !assert.NoError(t, err) {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			raw, _ := v.MarshalMsg(nil)
			_, _ = w.Write(raw)

		case http.MethodDelete:
			deleteCalls.Add(1)
			v, err := serverVM.Delete(objectId)
			if !assert.NoError(t, err) {
				http.Error(w, err.Error(), http.StatusNotFound)
				return
			}
			_ = serverStore.Delete(blockbucket.CompleteBlobKey(objectId))
			raw, _ := v.MarshalMsg(nil)
			_, _ = w.Write(raw)
		}
	}))
	defer srv.Close()

	baseURL, err := url.Parse(srv.URL + "/servers/s1/objects")
	require.NoError(t, err)

	up := NewUploader(baseURL, expectedToken, clientStore, clientVM, 50*time.Millisecond)
	defer func() { require.NoError(t, up.Close()) }()

	ctx := context.Background()

	// 1. Small pending chunk goes through batch_set and is promoted to complete
	_, err = clientStore.Put(blockbucket.PendingBlobKey("virtual:chunk:0:0"), bytes.NewReader([]byte("chunk-0-0")))
	require.NoError(t, err)
	require.NoError(t, up.UploadPending(ctx, "virtual:chunk:0:0"))
	require.Equal(t, int32(1), batchSetCalls.Load())

	existsPending, err := clientStore.Exists(blockbucket.PendingBlobKey("virtual:chunk:0:0"))
	require.NoError(t, err)
	require.False(t, existsPending)
	existsComplete, err := clientStore.Exists(blockbucket.CompleteBlobKey("virtual:chunk:0:0"))
	require.NoError(t, err)
	require.True(t, existsComplete)

	// Uploading identical pending chunk is a no-op
	_, err = clientStore.Put(blockbucket.PendingBlobKey("virtual:chunk:0:0"), bytes.NewReader([]byte("chunk-0-0")))
	require.NoError(t, err)
	require.NoError(t, up.UploadPending(ctx, "virtual:chunk:0:0"))
	require.Equal(t, int32(1), batchSetCalls.Load())

	// 2. Large file initial upload uses PUT, then small edit uses PATCH
	largeData := make([]byte, uploadLargeThreshold+4096)
	_, err = rand.Read(largeData)
	require.NoError(t, err)

	filePath := filepath.Join(t.TempDir(), "mod.jar")
	require.NoError(t, os.WriteFile(filePath, largeData, 0o644))
	require.NoError(t, up.UploadFile(ctx, "files:mods/mod.jar", filePath))
	require.Equal(t, int32(1), putCalls.Load())

	updatedData := append([]byte(nil), largeData...)
	copy(updatedData[1000:1512], bytes.Repeat([]byte{0x7f}, 512))
	require.NoError(t, os.WriteFile(filePath, updatedData, 0o644))
	require.NoError(t, up.UploadFile(ctx, "files:mods/mod.jar", filePath))
	require.Equal(t, int32(1), patchCalls.Load())

	// Verify server storage has exact updated bytes
	r, err := serverStore.Get(blockbucket.CompleteBlobKey("files:mods/mod.jar"))
	require.NoError(t, err)
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.NoError(t, r.Close())
	require.Equal(t, updatedData, got)

	// 3. Delete removes from server & client
	require.NoError(t, up.Delete(ctx, "files:mods/mod.jar"))
	require.Equal(t, int32(1), deleteCalls.Load())
	exists, err := serverStore.Exists(blockbucket.CompleteBlobKey("files:mods/mod.jar"))
	require.NoError(t, err)
	require.False(t, exists)
}
