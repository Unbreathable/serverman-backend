package auth

import (
	"context"
	"errors"
	"strings"

	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/google/uuid"
	"github.com/markbates/goth"
	"gorm.io/gorm"
)

// GetAccount loads an account by its ID.
func (a *Auth) GetAccount(ctx context.Context, accountID string) (Account, error) {
	var account Account
	err := a.services.DB.WithContext(ctx).First(&account, "id = ?", accountID).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return Account{}, localization.ErrAccountNotFound
	}
	return account, err
}

// GetAccountByProvider resolves an account through its linked provider credential.
func (a *Auth) GetAccountByProvider(ctx context.Context, provider, providerUserID string) (Account, error) {
	var credential Credential
	err := a.services.DB.WithContext(ctx).
		Preload("Account").
		Where("type = ? AND secret = ?", provider, providerUserID).
		First(&credential).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return Account{}, localization.ErrAccountNotFound
	}
	return credential.Account, err
}

// resolveOrCreateAccount returns the user's account ID, creating the account and credential if needed.
func (a *Auth) resolveOrCreateAccount(ctx context.Context, provider string, user goth.User) (string, error) {
	var accountID string

	err := a.services.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var credential Credential
		err := tx.Where("type = ? AND secret = ?", provider, user.UserID).First(&credential).Error
		if err == nil {
			accountID = credential.AccountID
			return nil
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}

		id := uuid.NewString()
		username := strings.TrimSpace(strings.ToLower(user.NickName))
		if username != "" {
			var count int64
			if err := tx.Model(&Account{}).Where("lower(username) = lower(?)", username).Count(&count).Error; err != nil {
				return err
			}
			if count > 0 {
				username = ""
			}
		}
		if username == "" {
			username = "user-" + id
		}

		account := Account{ID: id, Username: username}
		if err := tx.Create(&account).Error; err != nil {
			return err
		}
		credential = Credential{AccountID: account.ID, Type: provider, Secret: user.UserID}
		if err := tx.Create(&credential).Error; err != nil {
			return err
		}

		accountID = account.ID
		return nil
	})
	return accountID, err
}
