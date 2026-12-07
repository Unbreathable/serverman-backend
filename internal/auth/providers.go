package auth

import (
	"errors"
	"net/http"
	"os"
	"time"

	"github.com/markbates/goth"
	"github.com/markbates/goth/providers/github"
)

const GitHubProvider = "github"

// ProviderFactory creates a provider or returns nil, nil when it is disabled.
type ProviderFactory func() (goth.Provider, error)

// NewGitHubProvider creates the GitHub OAuth provider from the environment.
func NewGitHubProvider() (goth.Provider, error) {
	clientID, secret := os.Getenv("GITHUB_CLIENT"), os.Getenv("GITHUB_SECRET")
	if (clientID == "") != (secret == "") {
		return nil, errors.New("GitHub sign-in requires both GITHUB_CLIENT and GITHUB_SECRET")
	}
	if clientID == "" {
		return nil, nil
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
	return provider, nil
}
