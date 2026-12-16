package orchestrate

import (
	"bytes"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zeebo/xxh3"
)

func hashBytes(b []byte) string {
	sum := xxh3.Hash128(b).Bytes()
	return hex.EncodeToString(sum[:])
}

func TestDownloader_BatchAndSingle(t *testing.T) {
	serverStore, err := blockbucket.NewBadgerStorage(t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, serverStore.Close()) }()

	clientStore, err := blockbucket.NewBadgerStorage(t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, clientStore.Close()) }()

	small1 := []byte("chunk-data-1")
	small2 := []byte("chunk-data-2")
	large := bytes.Repeat([]byte("L"), downloadLargeThreshold+1024)

	_, err = serverStore.Put("complete:virtual:c1", bytes.NewReader(small1))
	require.NoError(t, err)
	_, err = serverStore.Put("complete:virtual:c2", bytes.NewReader(small2))
	require.NoError(t, err)
	_, err = serverStore.Put("complete:files:big.jar", bytes.NewReader(large))
	require.NoError(t, err)

	var batchCalls atomic.Int32
	var getCalls atomic.Int32
	const expectedToken = "test-secret-token"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !assert.Equal(t, expectedToken, r.Header.Get("Server-Token")) {
			http.Error(w, "bad token", http.StatusUnauthorized)
			return
		}

		if r.Method == http.MethodPost && r.URL.Path == "/servers/s1/objects/batch_get" {
			batchCalls.Add(1)
			raw, err := io.ReadAll(r.Body)
			if !assert.NoError(t, err) {
				http.Error(w, "read body", http.StatusBadRequest)
				return
			}
			var req blockbucket.BatchGetRequest
			_, err = req.UnmarshalMsg(raw)
			if !assert.NoError(t, err) {
				http.Error(w, "unmarshal", http.StatusBadRequest)
				return
			}

			w.Header().Set("Content-Type", "application/octet-stream")
			w.WriteHeader(http.StatusOK)
			assert.NoError(t, serverStore.GetStream(req.Keys, w))
			return
		}

		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/servers/s1/objects/") {
			getCalls.Add(1)
			key := blockbucket.BlobKey(strings.TrimPrefix(r.URL.Path, "/servers/s1/objects/"))
			reader, err := serverStore.Get(key)
			if err != nil {
				http.NotFound(w, r)
				return
			}
			defer reader.Close()
			w.WriteHeader(http.StatusOK)
			_, _ = io.Copy(w, reader)
			return
		}

		http.NotFound(w, r)
	}))
	defer srv.Close()

	baseURL, err := url.Parse(srv.URL + "/servers/s1/objects")
	require.NoError(t, err)

	dl := NewDownloader(baseURL, expectedToken, clientStore)
	defer func() { require.NoError(t, dl.Close()) }()

	outputs := dl.DownloadAll([]DownloadRequest{
		{Key: "complete:virtual:c1", ExpectedHash: hashBytes(small1), Batch: true},
		{Key: "complete:virtual:c2", ExpectedHash: hashBytes(small2), Batch: true},
		{Key: "complete:virtual:c1", ExpectedHash: hashBytes(small1), Batch: true}, // deduped
		{Key: "complete:files:big.jar", ExpectedHash: hashBytes(large), Batch: false},
	})
	require.Empty(t, outputs)
	require.Equal(t, int32(1), batchCalls.Load())
	require.Equal(t, int32(1), getCalls.Load())

	for key, want := range map[blockbucket.BlobKey][]byte{
		"complete:virtual:c1":    small1,
		"complete:virtual:c2":    small2,
		"complete:files:big.jar": large,
	} {
		r, err := clientStore.Get(key)
		require.NoError(t, err)
		got, err := io.ReadAll(r)
		require.NoError(t, err)
		require.NoError(t, r.Close())
		require.Equal(t, want, got)
	}
}
