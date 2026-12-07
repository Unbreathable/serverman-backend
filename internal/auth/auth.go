package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/Liphium/lutil"
	"github.com/Unbreathable/serverman-backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/internal/services"
	"github.com/markbates/goth"
	"github.com/markbates/goth/providers/github"
)

var log = lutil.NewLogger("auth")

const (
	GitHubProvider = "github"
)

// Auth manages OAuth providers, accounts, provider links, and sessions in Redis.
type Auth struct {
	services    *services.Services
	providers   map[string]goth.Provider
	frontendURL *url.URL
}

// New loads configured OAuth providers from the environment.
func New(svcs *services.Services) (*Auth, error) {
	a := &Auth{
		services:  svcs,
		providers: make(map[string]goth.Provider),
	}

	clientID, secret := os.Getenv("GITHUB_CLIENT"), os.Getenv("GITHUB_SECRET")
	if (clientID == "") != (secret == "") {
		return nil, errors.New("GitHub sign-in requires both GITHUB_CLIENT and GITHUB_SECRET")
	}
	if clientID != "" || os.Getenv("FRONTEND_URL") != "" {
		frontendURL, err := configuredURL("FRONTEND_URL")
		if err != nil {
			return nil, err
		}
		a.frontendURL = frontendURL
	}
	if clientID == "" {
		return a, nil
	}

	backendURL, err := configuredURL("BACKEND_URL")
	if err != nil {
		return nil, err
	}
	if path := backendURL.EscapedPath(); path != "" && path != "/" {
		return nil, errors.New("BACKEND_URL must be the public backend origin")
	}

	callback := backendURL.JoinPath("auth", GitHubProvider, "redirect")
	provider := github.New(clientID, secret, callback.String())
	provider.HTTPClient = &http.Client{Timeout: 10 * time.Second}
	a.providers[GitHubProvider] = provider

	return a, nil
}

// HasProvider reports whether the provider is configured.
func (a *Auth) HasProvider(slug string) bool {
	return a.providers[slug] != nil
}

// FrontendURL returns a copy of the configured frontend URL.
func (a *Auth) FrontendURL() *url.URL {
	if a.frontendURL == nil {
		return nil
	}
	frontend := *a.frontendURL
	return &frontend
}

// configuredURL reads an HTTP base URL used for callbacks and frontend redirects.
func configuredURL(name string) (*url.URL, error) {
	value, err := url.Parse(os.Getenv(name))
	if err != nil || (value.Scheme != "http" && value.Scheme != "https") ||
		value.Hostname() == "" || value.User != nil || value.RawQuery != "" || value.Fragment != "" {
		return nil, fmt.Errorf("%s must be an absolute HTTP or HTTPS URL", name)
	}
	return value, nil
}

// tokenHash returns the Redis representation of a credential.
func tokenHash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func accountKey(id string) string {
	return "account:" + id
}

func providerKey(provider, providerUserID string) string {
	return "auth:provider:" + provider + ":" + providerUserID
}

func usernameKey(username string) string {
	return "auth:username:" + username
}

func oauthStateKey(state string) string {
	return "auth:oauth:" + state
}

func sessionKey(hash string) string {
	return "auth:session:" + hash
}

// exchange fetches the provider identity without exposing provider credentials.
func exchange(provider goth.Provider, serialized, code string) (goth.User, error) {
	session, err := provider.UnmarshalSession(serialized)
	if err != nil {
		return goth.User{}, localization.ErrProvider.Base(fmt.Errorf("restore OAuth provider session: %w", err))
	}
	if _, err := session.Authorize(provider, url.Values{"code": {code}}); err != nil {
		return goth.User{}, localization.ErrProvider.Base(fmt.Errorf("exchange OAuth authorization code: %w", err))
	}
	user, err := provider.FetchUser(session)
	if err != nil {
		return goth.User{}, localization.ErrProvider.Base(fmt.Errorf("fetch OAuth provider user: %w", err))
	}
	return user, nil
}

// CompleteLogin claims the callback before contacting the provider and records the resulting account.
func (a *Auth) CompleteLogin(ctx context.Context, providerID, state, code string) error {
	provider := a.providers[providerID]
	if provider == nil || len(state) != tokenLength || code == "" {
		return localization.ErrInvalidSignIn
	}
	serialized, err := a.claimLogin(ctx, providerID, state)
	if err != nil {
		return err
	}
	user, err := exchange(provider, serialized, code)
	if err != nil {
		return err
	}
	if user.UserID == "" {
		return localization.ErrProvider.Base(errors.New("OAuth provider returned a user without an ID"))
	}
	return a.readyLogin(ctx, state, providerID, user)
}
