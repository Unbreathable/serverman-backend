package auth_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"uuid"

	"github.com/Liphium/magic/v4"
	"github.com/Liphium/magic/v4/mconfig"
	iauth "github.com/Unbreathable/serverman-backend/backend/internal/auth"
	routesauth "github.com/Unbreathable/serverman-backend/backend/routes/auth"
	"github.com/Unbreathable/serverman-backend/backend/starter"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"resty.dev/v3"
)

func TestMain(m *testing.M) {
	magic.PrepareTesting(m, starter.BuildMagicConfig())
}

func TestAuthE2E(t *testing.T) {
	require.NoError(t, magic.GetTestRunner().RunInstruction(mconfig.InstructionClearTables))

	mcUUID := uuid.New().String()
	mcUsername := "TestPlayer"
	expectedServerID := ""

	mojang := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/hasJoined" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		q := r.URL.Query()
		if q.Get("username") != mcUsername || q.Get("serverId") != expectedServerID {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"id":   strings.ReplaceAll(mcUUID, "-", ""),
			"name": mcUsername,
		})
	}))
	defer mojang.Close()

	prevURL := iauth.MojangServerURL
	iauth.MojangServerURL = mojang.URL
	t.Cleanup(func() { iauth.MojangServerURL = prevURL })

	client := resty.New().SetBaseURL(fmt.Sprintf("http://localhost:%s", os.Getenv("PORT")))
	defer client.Close()

	// Request challenge
	var ch routesauth.ChallengeResponse
	resp, err := client.R().
		SetBody(routesauth.ChallengeRequest{UUID: mcUUID}).
		SetResult(&ch).
		Post("/auth/challenge")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())
	require.NotEmpty(t, ch.Challenge)
	require.NotEmpty(t, ch.Token)

	// Confirm challenge
	expectedServerID = ch.Challenge
	var confirm routesauth.ConfirmResponse
	resp, err = client.R().
		SetBody(routesauth.ConfirmRequest{
			UUID:     mcUUID,
			Username: mcUsername,
			Token:    ch.Token,
		}).
		SetResult(&confirm).
		Post("/auth/confirm")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())
	require.NotEmpty(t, confirm.Token)

	// Verify session token works on an authenticated route
	resp, err = client.R().
		SetAuthToken(confirm.Token).
		Get("/servers")
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, resp.StatusCode())

	// Verify failed Mojang verification is rejected
	var badCh routesauth.ChallengeResponse
	resp, err = client.R().
		SetBody(routesauth.ChallengeRequest{UUID: mcUUID}).
		SetResult(&badCh).
		Post("/auth/challenge")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	expectedServerID = "different-challenge"
	resp, err = client.R().
		SetBody(routesauth.ConfirmRequest{
			UUID:     mcUUID,
			Username: mcUsername,
			Token:    badCh.Token,
		}).
		Post("/auth/confirm")
	require.NoError(t, err)
	assert.NotEqual(t, http.StatusOK, resp.StatusCode())
}
