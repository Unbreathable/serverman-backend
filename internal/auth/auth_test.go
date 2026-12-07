package auth_test

import (
	"testing"

	"github.com/Unbreathable/serverman-backend/internal/auth"
	"github.com/stretchr/testify/require"
)

func TestBackendURLRequiresOrigin(t *testing.T) {
	t.Setenv("GITHUB_CLIENT", "test-client")
	t.Setenv("GITHUB_SECRET", "test-secret")
	t.Setenv("FRONTEND_URL", "https://frontend.example")
	t.Setenv("BACKEND_URL", "https://backend.example/path")

	_, err := auth.New(nil)
	require.ErrorContains(t, err, "BACKEND_URL must be the public backend origin")
}

func TestNewWithoutProviders(t *testing.T) {
	t.Setenv("GITHUB_CLIENT", "")
	t.Setenv("GITHUB_SECRET", "")
	t.Setenv("FRONTEND_URL", "")
	t.Setenv("BACKEND_URL", "")

	a, err := auth.New(nil)
	require.NoError(t, err)
	require.False(t, a.HasProvider(auth.GitHubProvider))
	require.Nil(t, a.FrontendURL())
}
