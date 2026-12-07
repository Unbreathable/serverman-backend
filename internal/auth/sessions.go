package auth

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Unbreathable/serverman-backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/internal/services"
	"github.com/markbates/goth"
)

const (
	// The token is generated using Base64; this is the length of the underlying bytes.
	tokenBytes      = 32
	tokenLength     = (tokenBytes*8 + 5) / 6
	oauthTTL        = time.Hour
	handoffTTL      = 5 * time.Minute
	sessionLifetime = 7 * 24 * time.Hour

	oauthStarting = "starting"
	oauthPending  = "pending"
	oauthClaimed  = "claimed"
	oauthReady    = "ready"
	oauthRedeemed = "redeemed"
)

type oauthState struct {
	State     string    `json:"state"`
	Provider  string    `json:"provider"`
	Session   string    `json:"session,omitempty"`
	TokenHash string    `json:"token_hash,omitempty"`
	AccountID string    `json:"account_id,omitempty"`
	ExpiresAt time.Time `json:"expires_at"`
}

type sessionRecord struct {
	AccountID string    `json:"account_id"`
	ExpiresAt time.Time `json:"expires_at"`
}

// LoginAttempt contains the credentials for a pending OAuth login.
type LoginAttempt struct {
	URL   string
	State string
	Token string
}

// LoginSession contains the account and token issued after a successful login.
type LoginSession struct {
	ID       string
	Username string
	Token    string
}

// newToken generates a fixed-width, URL-safe credential.
func newToken() string {
	var entropy [tokenBytes]byte
	_, _ = rand.Read(entropy[:])
	return base64.RawURLEncoding.EncodeToString(entropy[:])
}

// BeginLogin saves the pending provider session and returns the two browser credentials separately.
func (a *Auth) BeginLogin(ctx context.Context, providerID string) (LoginAttempt, error) {
	provider := a.providers[providerID]
	if provider == nil {
		return LoginAttempt{}, localization.ErrInvalidSignIn
	}

	var pending oauthState
	var previous []byte
	var link, state, token string
	var session goth.Session
	var err error

	for i := 1; i <= 3; i++ {
		state, token = newToken(), newToken()

		pending = oauthState{
			State:     oauthStarting,
			Provider:  providerID,
			TokenHash: tokenHash(token),
		}
		raw, jsonErr := json.Marshal(pending)
		if jsonErr != nil {
			return LoginAttempt{}, jsonErr
		}

		// Try claiming state (collision protection, so we can try again)
		var ok bool
		ok, err = a.services.Redis.SetNX(ctx, oauthStateKey(state), raw, oauthTTL).Result()
		if err != nil {
			return LoginAttempt{}, localization.ErrServerError.Base(fmt.Errorf("redis error: %w", err))
		}
		if ok {
			previous = raw
			break
		}

		err = localization.ErrServerError.Base(errors.New("somehow the collision protection ran out of tries"))
	}
	if err != nil {
		return LoginAttempt{}, err
	}

	// Actually claim the session and stuff
	session, err = provider.BeginAuth(state)
	if err != nil {
		return LoginAttempt{}, localization.ErrProvider.Base(fmt.Errorf("provider begin auth: %w", err))
	}
	link, err = session.GetAuthURL()
	if err != nil {
		return LoginAttempt{}, localization.ErrProvider.Base(fmt.Errorf("get OAuth authorization URL: %w", err))
	}

	// Actually persist the real session
	pending.State = oauthPending
	pending.ExpiresAt = time.Now().Add(oauthTTL)
	pending.Session = session.Marshal()
	if err := a.saveLogin(ctx, state, pending, previous); err != nil {
		return LoginAttempt{}, err
	}

	return LoginAttempt{URL: link, State: state, Token: token}, nil
}

// CompleteLogin claims the callback before contacting the provider and records the resulting account.
func (a *Auth) CompleteLogin(ctx context.Context, providerID, state, code string) error {
	provider := a.providers[providerID]
	if provider == nil || len(state) != tokenLength || code == "" {
		return localization.ErrInvalidSignIn
	}
	login, previous, err := a.readLogin(ctx, state, oauthPending)
	if err != nil {
		return err
	}
	if login.Provider != providerID {
		return localization.ErrInvalidSignIn
	}

	serialized := login.Session
	login.Session = ""
	login.State = oauthClaimed
	if err := a.saveLogin(ctx, state, login, previous); err != nil {
		return err
	}

	user, err := exchange(provider, serialized, code)
	if err != nil {
		return err
	}
	if user.UserID == "" {
		return localization.ErrProvider.Base(errors.New("OAuth provider returned a user without an ID"))
	}

	// Reload after the provider exchange, which may outlast the claim.
	login, previous, err = a.readLogin(ctx, state, oauthClaimed)
	if err != nil {
		return err
	}
	if login.Provider != providerID {
		return localization.ErrInvalidSignIn
	}

	login.AccountID, err = a.resolveOrCreateAccount(ctx, providerID, user)
	if err != nil {
		return err
	}
	login.State = oauthReady
	if deadline := time.Now().Add(handoffTTL); !login.ExpiresAt.Before(deadline) {
		login.ExpiresAt = deadline
	}
	return a.saveLogin(ctx, state, login, previous)
}

// RedeemLogin consumes the handoff before creating a session.
func (a *Auth) RedeemLogin(ctx context.Context, state, loginToken string) (LoginSession, error) {
	if len(state) != tokenLength || len(loginToken) != tokenLength {
		return LoginSession{}, localization.ErrInvalidSignIn
	}

	login, previous, err := a.readLogin(ctx, state, oauthReady)
	if err != nil {
		return LoginSession{}, err
	}
	proof := tokenHash(loginToken)
	if subtle.ConstantTimeCompare([]byte(proof), []byte(login.TokenHash)) != 1 {
		return LoginSession{}, localization.ErrInvalidSignIn
	}

	account, err := a.GetAccount(ctx, login.AccountID)
	if err != nil {
		return LoginSession{}, err
	}

	// Only the request that consumes the handoff may issue a session.
	redeemed := oauthState{State: oauthRedeemed, ExpiresAt: login.ExpiresAt}
	if err := a.saveLogin(ctx, state, redeemed, previous); err != nil {
		return LoginSession{}, err
	}

	token := newToken()
	record := sessionRecord{
		AccountID: account.ID,
		ExpiresAt: time.Now().Add(sessionLifetime),
	}
	raw, err := json.Marshal(record)
	if err != nil {
		return LoginSession{}, err
	}
	created, err := a.services.Redis.SetNX(ctx, sessionKey(tokenHash(token)), raw, sessionLifetime).Result()
	if err != nil {
		return LoginSession{}, err
	}
	if !created {
		return LoginSession{}, localization.ErrInvalidSignIn
	}

	return LoginSession{ID: account.ID, Username: account.Username, Token: token}, nil
}

// CheckSession reports whether the session token is valid and belongs to an existing account.
func (a *Auth) CheckSession(ctx context.Context, token string) (bool, error) {
	_, err := a.GetSessionAccount(ctx, token)
	if errors.Is(err, localization.ErrSessionNotFound) || errors.Is(err, localization.ErrAccountNotFound) {
		return false, nil
	}
	return err == nil, err
}

// GetSessionAccount resolves the account associated with a valid session token.
func (a *Auth) GetSessionAccount(ctx context.Context, token string) (Account, error) {
	if len(token) != tokenLength {
		return Account{}, localization.ErrSessionNotFound
	}

	key := sessionKey(tokenHash(token))
	record, _, err := services.ReadRedisJSON[sessionRecord](ctx, a.services.Redis, key, localization.ErrSessionNotFound)
	if err != nil {
		return Account{}, err
	}
	if !time.Now().Before(record.ExpiresAt) {
		_ = a.services.Redis.Del(ctx, key).Err()
		return Account{}, localization.ErrSessionNotFound
	}

	return a.GetAccount(ctx, record.AccountID)
}

// RevokeSession deletes a session from Redis.
func (a *Auth) RevokeSession(ctx context.Context, token string) error {
	if len(token) != tokenLength {
		return nil
	}
	return a.services.Redis.Del(ctx, sessionKey(tokenHash(token))).Err()
}

func (a *Auth) readLogin(ctx context.Context, state, phase string) (oauthState, []byte, error) {
	login, previous, err := services.ReadRedisJSON[oauthState](ctx, a.services.Redis, oauthStateKey(state), localization.ErrInvalidSignIn)
	if err != nil {
		return oauthState{}, nil, err
	}
	if !time.Now().Before(login.ExpiresAt) || login.State != phase {
		return oauthState{}, nil, localization.ErrInvalidSignIn
	}
	return login, previous, nil
}

func (a *Auth) saveLogin(ctx context.Context, state string, login oauthState, previous ...[]byte) error {
	ttl := time.Until(login.ExpiresAt)
	if ttl <= 0 {
		return localization.ErrInvalidSignIn
	}
	err := services.WriteRedisJSON(ctx, a.services.Redis, oauthStateKey(state), login, ttl, previous...)
	if errors.Is(err, services.ErrRedisValueChanged) {
		return localization.ErrInvalidSignIn
	}
	return err
}
