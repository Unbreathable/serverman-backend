package auth

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"gorm.io/gorm"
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

// transitionOAuth atomically advances an unexpired OAuth state from one phase to the next.
func transitionOAuth(db *gorm.DB, state, fromPhase string, updates map[string]any) error {
	res := db.Model(&OAuthState{}).
		Where("state = ? AND phase = ? AND expires_at > ?", state, fromPhase, time.Now()).
		Updates(updates)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return localization.ErrInvalidSignIn
	}
	return nil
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
		return LoginAttempt{}, localization.ErrProvider.Base(fmt.Errorf("provider begin auth: %w", err))
	}
	link, err := session.GetAuthURL()
	if err != nil {
		return LoginAttempt{}, localization.ErrProvider.Base(fmt.Errorf("get OAuth authorization URL: %w", err))
	}

	pending := OAuthState{
		State:     state,
		Phase:     oauthPending,
		Provider:  providerID,
		Session:   session.Marshal(),
		TokenHash: tokenHash(token),
		ExpiresAt: time.Now().Add(oauthTTL),
	}
	if err := a.services.DB.WithContext(ctx).Create(&pending).Error; err != nil {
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

	db := a.services.DB.WithContext(ctx)
	var login OAuthState
	if err := db.Where("state = ? AND provider = ? AND phase = ? AND expires_at > ?", state, providerID, oauthPending, time.Now()).
		First(&login).Error; err != nil {
		return localization.ErrInvalidSignIn
	}
	if err := transitionOAuth(db, state, oauthPending, map[string]any{"phase": oauthClaimed, "session": ""}); err != nil {
		return err
	}

	user, err := exchange(provider, login.Session, code)
	if err != nil {
		return err
	}
	if user.UserID == "" {
		return localization.ErrProvider.Base(errors.New("OAuth provider returned a user without an ID"))
	}

	accountID, err := a.resolveOrCreateAccount(ctx, providerID, user)
	if err != nil {
		return err
	}

	expiresAt := login.ExpiresAt
	if deadline := time.Now().Add(handoffTTL); !expiresAt.Before(deadline) {
		expiresAt = deadline
	}
	return transitionOAuth(db, state, oauthClaimed, map[string]any{
		"phase":      oauthReady,
		"account_id": accountID,
		"expires_at": expiresAt,
	})
}

// RedeemLogin consumes the handoff before creating a PostgreSQL session.
func (a *Auth) RedeemLogin(ctx context.Context, state, loginToken string) (LoginSession, error) {
	if len(state) != tokenLength || len(loginToken) != tokenLength {
		return LoginSession{}, localization.ErrInvalidSignIn
	}

	db := a.services.DB.WithContext(ctx)
	var login OAuthState
	if err := db.Where("state = ? AND phase = ? AND expires_at > ?", state, oauthReady, time.Now()).
		First(&login).Error; err != nil {
		return LoginSession{}, localization.ErrInvalidSignIn
	}
	if subtle.ConstantTimeCompare([]byte(tokenHash(loginToken)), []byte(login.TokenHash)) != 1 {
		return LoginSession{}, localization.ErrInvalidSignIn
	}
	if err := transitionOAuth(db, state, oauthReady, map[string]any{"phase": oauthRedeemed}); err != nil {
		return LoginSession{}, err
	}

	account, err := a.GetAccount(ctx, login.AccountID)
	if err != nil {
		return LoginSession{}, err
	}

	token := newToken()
	record := Session{
		AccountID: account.ID,
		TokenHash: tokenHash(token),
		EndsAt:    time.Now().Add(sessionLifetime),
	}
	err = db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("account_id = ?", account.ID).Delete(&Session{}).Error; err != nil {
			return err
		}
		return tx.Create(&record).Error
	})
	if err != nil {
		return LoginSession{}, err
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

	var record Session
	err := a.services.DB.WithContext(ctx).
		Preload("Account").
		Where("token_hash = ?", tokenHash(token)).
		First(&record).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return Account{}, localization.ErrSessionNotFound
	}
	if err != nil {
		return Account{}, err
	}
	if !time.Now().Before(record.EndsAt) {
		_ = a.services.DB.WithContext(ctx).Delete(&Session{}, "id = ?", record.ID).Error
		return Account{}, localization.ErrSessionNotFound
	}

	return record.Account, nil
}

// RevokeSession deletes a session from PostgreSQL.
func (a *Auth) RevokeSession(ctx context.Context, token string) error {
	if len(token) != tokenLength {
		return nil
	}
	return a.services.DB.WithContext(ctx).
		Where("token_hash = ?", tokenHash(token)).
		Delete(&Session{}).Error
}
