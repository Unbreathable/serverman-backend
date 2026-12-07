package auth

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"

	"github.com/Liphium/lutil"
	"github.com/Unbreathable/serverman-backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/internal/services"
	"github.com/markbates/goth"
)

var log = lutil.NewLogger("auth")

// Auth manages OAuth providers, accounts, provider links, and sessions in Redis.
type Auth struct {
	services    *services.Services
	providers   map[string]goth.Provider
	frontendURL *url.URL
}

// New registers the providers returned by the supplied factories.
func New(svcs *services.Services, factories ...ProviderFactory) (*Auth, error) {
	a := &Auth{
		services:  svcs,
		providers: make(map[string]goth.Provider),
	}

	for _, create := range factories {
		provider, err := create()
		if err != nil {
			return nil, err
		}
		if provider != nil {
			a.providers[provider.Name()] = provider
		}
	}

	if len(a.providers) > 0 || os.Getenv("FRONTEND_URL") != "" {
		frontendURL, err := configuredURL("FRONTEND_URL")
		if err != nil {
			return nil, err
		}
		a.frontendURL = frontendURL
	}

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
	return services.PrefixAccounts + ":" + id
}

func providerKey(provider, providerUserID string) string {
	return services.PrefixAuthProviders + ":" + provider + ":" + providerUserID
}

func usernameKey(username string) string {
	return services.PrefixAuthUsernames + ":" + username
}

func oauthStateKey(state string) string {
	return services.PrefixAuthOAuth + ":" + state
}

func sessionKey(hash string) string {
	return services.PrefixAuthSessions + ":" + hash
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
