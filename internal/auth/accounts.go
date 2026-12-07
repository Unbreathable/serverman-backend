package auth

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/Unbreathable/serverman-backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/internal/services"
	"github.com/google/uuid"
	"github.com/markbates/goth"
	"github.com/redis/go-redis/v9"
)

// ProviderLink represents a linked OAuth provider stored on an account.
type ProviderLink struct {
	Provider string `json:"provider"`
	Secret   string `json:"secret"`
}

// Account is the main account record stored as a single JSON document in Redis.
type Account struct {
	ID        string         `json:"id"`
	Username  string         `json:"username"`
	Providers []ProviderLink `json:"providers"`
}

// GetAccount loads an account by its ID.
func (a *Auth) GetAccount(ctx context.Context, accountID string) (Account, error) {
	account, _, err := a.readAccount(ctx, accountID)
	return account, err
}

func (a *Auth) readAccount(ctx context.Context, accountID string) (Account, []byte, error) {
	return services.ReadRedisJSON[Account](ctx, a.services.Redis, accountKey(accountID), localization.ErrAccountNotFound)
}

// GetAccountByProvider resolves an account through its provider lookup key.
func (a *Auth) GetAccountByProvider(ctx context.Context, provider, providerUserID string) (Account, error) {
	accountID, err := a.services.Redis.Get(ctx, providerKey(provider, providerUserID)).Result()
	if errors.Is(err, redis.Nil) {
		return Account{}, localization.ErrAccountNotFound
	}
	if err != nil {
		return Account{}, err
	}

	return a.GetAccount(ctx, accountID)
}

// ListProviders returns all providers linked to an account.
func (a *Auth) ListProviders(ctx context.Context, accountID string) ([]ProviderLink, error) {
	account, err := a.GetAccount(ctx, accountID)
	if err != nil {
		return nil, err
	}
	return slices.Clone(account.Providers), nil
}

// LinkProvider attaches a new provider identity to an existing account and creates the provider lookup key.
func (a *Auth) LinkProvider(ctx context.Context, accountID, provider, providerUserID string) (Account, error) {
	account, previous, err := a.readAccount(ctx, accountID)
	if err != nil {
		return Account{}, err
	}

	pKey := providerKey(provider, providerUserID)
	claimed, err := a.services.Redis.SetNX(ctx, pKey, accountID, 0).Result()
	if err != nil {
		return Account{}, err
	}
	if !claimed {
		existingID, err := a.services.Redis.Get(ctx, pKey).Result()
		if err != nil {
			return Account{}, err
		}
		if existingID == accountID {
			return account, nil
		}
		return Account{}, localization.ErrProviderAlreadyUsed
	}

	account.Providers = append(account.Providers, ProviderLink{
		Provider: provider,
		Secret:   providerUserID,
	})
	if err := a.saveAccount(ctx, account, []string{pKey}, previous); err != nil {
		return Account{}, err
	}

	return account, nil
}

// UnlinkProvider removes a provider from an account and deletes its provider lookup key.
func (a *Auth) UnlinkProvider(ctx context.Context, accountID, provider string) (Account, error) {
	account, previous, err := a.readAccount(ctx, accountID)
	if err != nil {
		return Account{}, err
	}

	idx := slices.IndexFunc(account.Providers, func(link ProviderLink) bool {
		return link.Provider == provider
	})
	if idx == -1 {
		return Account{}, localization.ErrProviderNotLinked
	}
	if len(account.Providers) <= 1 {
		return Account{}, localization.ErrCannotUnlinkLast
	}

	removed := account.Providers[idx]
	account.Providers = slices.Delete(account.Providers, idx, idx+1)

	if err := a.saveAccount(ctx, account, nil, previous); err != nil {
		return Account{}, err
	}
	if err := a.services.Redis.Del(ctx, providerKey(removed.Provider, removed.Secret)).Err(); err != nil {
		return Account{}, err
	}

	return account, nil
}

// UpdateUsername changes an account's username while keeping username uniqueness.
func (a *Auth) UpdateUsername(ctx context.Context, accountID, username string) (Account, error) {
	username = normalizeUsername(username)
	if username == "" {
		return Account{}, localization.ErrInvalidUsername
	}

	account, previous, err := a.readAccount(ctx, accountID)
	if err != nil {
		return Account{}, err
	}
	if account.Username == username {
		return account, nil
	}

	newKey := usernameKey(username)
	claimed, err := a.services.Redis.SetNX(ctx, newKey, accountID, 0).Result()
	if err != nil {
		return Account{}, err
	}
	if !claimed {
		return Account{}, localization.ErrUsernameTaken
	}

	oldKey := usernameKey(account.Username)
	account.Username = username
	if err := a.saveAccount(ctx, account, []string{newKey}, previous); err != nil {
		return Account{}, err
	}
	_ = a.services.Redis.Del(ctx, oldKey).Err()

	return account, nil
}

// DeleteAccount deletes an account along with its username and provider lookup keys.
func (a *Auth) DeleteAccount(ctx context.Context, accountID string) error {
	account, err := a.GetAccount(ctx, accountID)
	if err != nil {
		return err
	}

	keys := make([]string, 0, len(account.Providers)+2)
	keys = append(keys, accountKey(account.ID), usernameKey(account.Username))
	for _, link := range account.Providers {
		keys = append(keys, providerKey(link.Provider, link.Secret))
	}

	return a.services.Redis.Del(ctx, keys...).Err()
}

// resolveOrCreateAccount finds the existing account for a provider identity or creates a new one.
func (a *Auth) resolveOrCreateAccount(ctx context.Context, provider string, user goth.User) (string, error) {
	pKey := providerKey(provider, user.UserID)
	existingID, err := a.services.Redis.Get(ctx, pKey).Result()
	if err == nil {
		return existingID, nil
	}
	if !errors.Is(err, redis.Nil) {
		return "", err
	}

	id := uuid.NewString()
	claimed, err := a.services.Redis.SetNX(ctx, pKey, id, 0).Result()
	if err != nil {
		return "", err
	}
	if !claimed {
		return a.services.Redis.Get(ctx, pKey).Result()
	}

	username, err := a.claimUsername(ctx, id, normalizeUsername(user.NickName))
	if err != nil {
		_ = a.services.Redis.Del(ctx, pKey).Err()
		return "", err
	}

	account := Account{
		ID:       id,
		Username: username,
		Providers: []ProviderLink{
			{
				Provider: provider,
				Secret:   user.UserID,
			},
		},
	}
	if err := a.saveAccount(ctx, account, []string{pKey, usernameKey(username)}); err != nil {
		return "", err
	}

	return id, nil
}

// claimUsername reserves the preferred username if available, otherwise falls back to "user-<id>".
func (a *Auth) claimUsername(ctx context.Context, accountID, preferred string) (string, error) {
	if preferred != "" {
		claimed, err := a.services.Redis.SetNX(ctx, usernameKey(preferred), accountID, 0).Result()
		if err != nil {
			return "", err
		}
		if claimed {
			return preferred, nil
		}
	}

	fallback := "user-" + accountID
	if err := a.services.Redis.Set(ctx, usernameKey(fallback), accountID, 0).Err(); err != nil {
		return "", err
	}
	return fallback, nil
}

func normalizeUsername(username string) string {
	return strings.TrimSpace(strings.ToLower(username))
}

// saveAccount releases newly reserved lookup keys if the account write fails.
func (a *Auth) saveAccount(ctx context.Context, account Account, reservedKeys []string, previous ...[]byte) error {
	err := services.WriteRedisJSON(ctx, a.services.Redis, accountKey(account.ID), account, 0, previous...)
	if err != nil && len(reservedKeys) > 0 {
		_ = a.services.Redis.Del(ctx, reservedKeys...).Err()
	}
	return err
}
