package servers_test

import (
	"fmt"
	"net/http"
	"os"
	"testing"
	"uuid"

	"github.com/Liphium/magic/v4"
	"github.com/Liphium/magic/v4/mconfig"
	"github.com/Unbreathable/serverman-backend/backend/internal/auth"
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
	"github.com/Unbreathable/serverman-backend/backend/internal/services"
	routesauth "github.com/Unbreathable/serverman-backend/backend/routes/auth"
	routeservers "github.com/Unbreathable/serverman-backend/backend/routes/servers"
	"github.com/Unbreathable/serverman-backend/backend/starter"
	"github.com/stretchr/testify/require"
	"resty.dev/v3"
)

func TestMain(m *testing.M) {
	magic.PrepareTesting(m, starter.BuildMagicConfig())
}

func loginClient(t *testing.T, baseURL, mcUUID string) *resty.Client {
	t.Helper()

	client := resty.New().SetBaseURL(baseURL)
	t.Cleanup(func() { _ = client.Close() })

	var ch routesauth.ChallengeResponse
	resp, err := client.R().
		SetBody(routesauth.ChallengeRequest{UUID: mcUUID}).
		SetResult(&ch).
		Post("/auth/challenge")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	var confirm routesauth.ConfirmResponse
	resp, err = client.R().
		SetBody(routesauth.ConfirmRequest{UUID: mcUUID, Token: ch.Token}).
		SetResult(&confirm).
		Post("/auth/confirm")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	return client.SetAuthToken(confirm.Token)
}

func TestServersE2E(t *testing.T) {
	require.NoError(t, magic.GetTestRunner().RunInstruction(mconfig.InstructionClearTables))

	baseURL := fmt.Sprintf("http://localhost:%s", os.Getenv("PORT"))
	svcs := services.Connect()

	ownerUUID := uuid.New().String()
	memberUUID := uuid.New().String()

	owner := loginClient(t, baseURL, ownerUUID)
	member := loginClient(t, baseURL, memberUUID)

	var memberAccount auth.Account
	require.NoError(t, svcs.DB.Where("id = ?", memberUUID).First(&memberAccount).Error)

	// Create server
	var created servers.ServerRecord
	resp, err := owner.R().
		SetBody(routeservers.CreateServerRequest{Name: "Test SMP"}).
		SetResult(&created).
		Post("/servers")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())
	require.Equal(t, "Test SMP", created.Name)

	// List servers
	var list []servers.ServerRecord
	resp, err = owner.R().SetResult(&list).Get("/servers")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())
	require.Len(t, list, 1)
	require.Equal(t, created.ID, list[0].ID)

	// Get server
	var got routeservers.GetServerResponse
	resp, err = owner.R().SetResult(&got).Get("/servers/" + created.ID.String())
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())
	require.Equal(t, created.ID, got.ID)
	require.Len(t, got.Members, 1)

	// Add member
	var added routeservers.MemberAddResponse
	resp, err = owner.R().
		SetBody(routeservers.MemberAddRequest{Name: memberAccount.Username}).
		SetResult(&added).
		Post("/servers/" + created.ID.String() + "/members")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())
	require.Equal(t, memberUUID, added.ID)

	// Member can now list the server
	var memberList []servers.ServerRecord
	resp, err = member.R().SetResult(&memberList).Get("/servers")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())
	require.Len(t, memberList, 1)

	// Remove member
	resp, err = owner.R().Delete("/servers/" + created.ID.String() + "/members/" + memberUUID)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	// Delete server
	resp, err = owner.R().Delete("/servers/" + created.ID.String())
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	// List servers should now be empty
	var emptyList []servers.ServerRecord
	resp, err = owner.R().SetResult(&emptyList).Get("/servers")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())
	require.Empty(t, emptyList)
}
