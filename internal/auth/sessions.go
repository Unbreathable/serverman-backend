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
	"github.com/markbates/goth"
	"github.com/redis/go-redis/v9"
)

const (
	// The token is generated using Base64; this is the length of the underlying bytes.
	tokenBytes      = 32
	tokenLength     = (tokenBytes*8 + 5) / 6
	oauthTTL        = time.Hour
	handoffTTL      = 5 * time.Minute
	sessionLifetime = 7 * 24 * time.Hour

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

	state, token := newToken(), newToken()
	session, err := provider.BeginAuth(state)
	if err != nil {
		return LoginAttempt{}, localization.ErrProvider.Base(fmt.Errorf("start OAuth provider session: %w", err))
	}
	link, err := session.GetAuthURL()
	if err != nil {
		return LoginAttempt{}, localization.ErrProvider.Base(fmt.Errorf("get OAuth authorization URL: %w", err))
	}

	pending := oauthState{
		State:     oauthPending,
		Provider:  providerID,
		Session:   session.Marshal(),
		TokenHash: tokenHash(token),
		ExpiresAt: time.Now().Add(oauthTTL),
	}
	raw, err := json.Marshal(pending)
	if err != nil {
		return LoginAttempt{}, err
	}

	ok, err := a.services.Redis.SetNX(ctx, oauthStateKey(state), raw, oauthTTL).Result()
	if err != nil {
		return LoginAttempt{}, err
	}
	if !ok {
		return LoginAttempt{}, localization.ErrInvalidSignIn
	}

	return LoginAttempt{URL: link, State: state, Token: token}, nil
}

// claimLogin removes the provider session from Redis while retaining the browser token hash.
func (a *Auth) claimLogin(ctx context.Context, providerID, state string) (string, error) {
	login, err := a.readLogin(ctx, state)
	if err != nil {
		return "", err
	}
	if login.Provider != providerID || login.State != oauthPending {
		return "", localization.ErrInvalidSignIn
	}

	serialized := login.Session
	login.Session = ""
	login.State = oauthClaimed

	ttl := time.Until(login.ExpiresAt)
	if ttl <= 0 {
		return "", localization.ErrInvalidSignIn
	}
	if err := a.saveLogin(ctx, state, login, ttl); err != nil {
		return "", err
	}
	return serialized, nil
}

// readyLogin resolves the account and makes the handoff redeemable.
func (a *Auth) readyLogin(ctx context.Context, state, provider string, user goth.User) error {
	login, err := a.readLogin(ctx, state)
	if err != nil {
		return err
	}
	if login.Provider != provider || login.State != oauthClaimed {
		return localization.ErrInvalidSignIn
	}

	accountID, err := a.resolveOrCreateAccount(ctx, provider, user)
	if err != nil {
		return err
	}

	login.AccountID = accountID
	login.State = oauthReady
	login.ExpiresAt = minTime(login.ExpiresAt, time.Now().Add(handoffTTL))

	ttl := time.Until(login.ExpiresAt)
	if ttl <= 0 {
		return localization.ErrInvalidSignIn
	}
	return a.saveLogin(ctx, state, login, ttl)
}

// RedeemLogin creates a session and marks the handoff as redeemed.
func (a *Auth) RedeemLogin(ctx context.Context, state, loginToken string) (LoginSession, error) {
	if len(state) != tokenLength || len(loginToken) != tokenLength {
		return LoginSession{}, localization.ErrInvalidSignIn
	}

	login, err := a.readLogin(ctx, state)
	if err != nil {
		return LoginSession{}, err
	}

	proof := tokenHash(loginToken)
	if login.State != oauthReady || subtle.ConstantTimeCompare([]byte(proof), []byte(login.TokenHash)) != 1 {
		return LoginSession{}, localization.ErrInvalidSignIn
	}

	account, err := a.GetAccount(ctx, login.AccountID)
	if err != nil {
		return LoginSession{}, err
	}

	token := newToken()
	record := sessionRecord{
		AccountID: account.ID,
		ExpiresAt: time.Now().Add(sessionLifetime),
	}
	rawSession, err := json.Marshal(record)
	if err != nil {
		return LoginSession{}, err
	}
	if err := a.services.Redis.Set(ctx, sessionKey(tokenHash(token)), rawSession, sessionLifetime).Err(); err != nil {
		return LoginSession{}, err
	}

	redeemed := oauthState{State: oauthRedeemed, ExpiresAt: login.ExpiresAt}
	if ttl := time.Until(redeemed.ExpiresAt); ttl > 0 {
		_ = a.saveLogin(ctx, state, redeemed, ttl)
	}

	return LoginSession{ID: account.ID, Username: account.Username, Token: token}, nil
}

// CheckSession reports whether the session token is valid and belongs to an existing account.
func (a *Auth) CheckSession(ctx context.Context, token string) (bool, error) {
	_, err := a.GetSessionAccount(ctx, token)
	if errors.Is(err, localization.ErrSessionNotFound) || errors.Is(err, localization.ErrAccountNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// GetSessionAccount resolves the account associated with a valid session token.
func (a *Auth) GetSessionAccount(ctx context.Context, token string) (Account, error) {
	if len(token) != tokenLength {
		return Account{}, localization.ErrSessionNotFound
	}

	key := sessionKey(tokenHash(token))
	raw, err := a.services.Redis.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return Account{}, localization.ErrSessionNotFound
	}
	if err != nil {
		return Account{}, err
	}

	var record sessionRecord
	if err := json.Unmarshal(raw, &record); err != nil {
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

func (a *Auth) readLogin(ctx context.Context, state string) (oauthState, error) {
	raw, err := a.services.Redis.Get(ctx, oauthStateKey(state)).Bytes()
	if errors.Is(err, redis.Nil) {
		return oauthState{}, localization.ErrInvalidSignIn
	}
	if err != nil {
		return oauthState{}, err
	}

	var login oauthState
	if err := json.Unmarshal(raw, &login); err != nil {
		return oauthState{}, err
	}
	if !time.Now().Before(login.ExpiresAt) {
		return oauthState{}, localization.ErrInvalidSignIn
	}
	return login, nil
}

func (a *Auth) saveLogin(ctx context.Context, state string, login oauthState, ttl time.Duration) error {
	raw, err := json.Marshal(login)
	if err != nil {
		return err
	}
	return a.services.Redis.Set(ctx, oauthStateKey(state), raw, ttl).Err()
}

func minTime(first, second time.Time) time.Time {
	if first.Before(second) {
		return first
	}
	return second
}
