package auth_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/Liphium/magic/v4"
	"github.com/Liphium/magic/v4/mconfig"
	"github.com/Unbreathable/serverman-backend/internal/auth"
	"github.com/Unbreathable/serverman-backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/internal/services"
	"github.com/Unbreathable/serverman-backend/starter"
	"github.com/markbates/goth"
	"github.com/markbates/goth/providers/github"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	magic.PrepareTesting(m, starter.BuildMagicConfig())
}

func TestAuthLoop(t *testing.T) {
	runner := magic.GetTestRunner()
	require.NoError(t, runner.RunInstruction(mconfig.InstructionDropTables))

	t.Setenv("FRONTEND_URL", "https://frontend.example")
	svcs := services.Connect()
	t.Cleanup(func() { require.NoError(t, svcs.Redis.Close()) })

	// Route Goth's OAuth exchange to local endpoints and let Magic run Redis.
	mux := http.NewServeMux()
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		if r.FormValue("code") != "test-code" {
			http.Error(w, "invalid authorization code", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"test-access-token","token_type":"Bearer"}`)
	})
	mux.HandleFunc("GET /user", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-access-token" {
			http.Error(w, "invalid access token", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":123,"login":"TestUser","email":"user@example.com"}`)
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	const slug = "test-github"
	const callback = "https://backend.example/auth/test-github/redirect"
	a, err := auth.New(svcs, func() (goth.Provider, error) {
		provider := github.NewCustomisedURL(
			"test-client", "test-secret", callback,
			server.URL+"/authorize", server.URL+"/token", server.URL+"/user", server.URL+"/emails",
		)
		provider.SetName(slug)
		provider.HTTPClient = server.Client()
		return provider, nil
	})
	require.NoError(t, err)
	require.True(t, a.HasProvider(slug))

	ctx := t.Context()
	attempt, err := a.BeginLogin(ctx, slug)
	require.NoError(t, err)
	authorizationURL, err := url.Parse(attempt.URL)
	require.NoError(t, err)
	require.Equal(t, "/authorize", authorizationURL.Path)
	require.Equal(t, attempt.State, authorizationURL.Query().Get("state"))
	require.Equal(t, callback, authorizationURL.Query().Get("redirect_uri"))
	require.NoError(t, a.CompleteLogin(ctx, slug, attempt.State, "test-code"))

	type redemption struct {
		session auth.LoginSession
		err     error
	}
	start := make(chan struct{})
	results := make(chan redemption, 2)
	for range 2 {
		go func() {
			<-start
			session, err := a.RedeemLogin(ctx, attempt.State, attempt.Token)
			results <- redemption{session: session, err: err}
		}()
	}
	close(start)

	first, second := <-results, <-results
	if first.err != nil {
		first, second = second, first
	}
	require.NoError(t, first.err)
	require.ErrorIs(t, second.err, localization.ErrInvalidSignIn)
	session := first.session
	require.NotEmpty(t, session.Token)
	require.Equal(t, "testuser", session.Username)

	account, err := a.GetAccountByProvider(ctx, slug, "123")
	require.NoError(t, err)
	require.Equal(t, session.ID, account.ID)
	sessionAccount, err := a.GetSessionAccount(ctx, session.Token)
	require.NoError(t, err)
	require.Equal(t, account, sessionAccount)

	_, err = a.RedeemLogin(ctx, attempt.State, attempt.Token)
	require.ErrorIs(t, err, localization.ErrInvalidSignIn)
	require.NoError(t, a.RevokeSession(ctx, session.Token))
	valid, err := a.CheckSession(ctx, session.Token)
	require.NoError(t, err)
	require.False(t, valid)
}
