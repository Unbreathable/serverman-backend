package auth_test

import (
	"net/http"
	"os"
	"testing"
	"uuid"

	"github.com/Liphium/magic/v4"
	"github.com/Liphium/magic/v4/mconfig"
	routesauth "github.com/Unbreathable/serverman-backend/backend/routes/auth"
	"github.com/Unbreathable/serverman-backend/backend/starter"
	"github.com/stretchr/testify/require"
	"resty.dev/v3"
)

func TestMain(m *testing.M) {
	magic.PrepareTesting(m, starter.BuildMagicConfig())
}

func TestAuthE2E(t *testing.T) {
	require.NoError(t, magic.GetTestRunner().RunInstruction(mconfig.InstructionClearTables))

	client := resty.New().SetBaseURL(os.Getenv("BACKEND_URL"))
	defer client.Close()

	mcUUID := uuid.New().String()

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
	var confirm routesauth.ConfirmResponse
	resp, err = client.R().
		SetBody(routesauth.ConfirmRequest{UUID: mcUUID, Token: ch.Token}).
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
	require.Equal(t, http.StatusOK, resp.StatusCode())
}
