package auth

import (
	"fmt"
	"time"

	"gorm.io/gorm"
)

// Account is a registered user stored in PostgreSQL.
type Account struct {
	ID        string `gorm:"primaryKey;type:uuid;default:uuid_generate_v4()"`
	Username  string `gorm:"type:text;not null"`
	CreatedAt time.Time
	UpdatedAt time.Time
}

// Credential links an OAuth provider identity to an account.
type Credential struct {
	ID        string  `gorm:"primaryKey;type:uuid;default:uuid_generate_v4()"`
	AccountID string  `gorm:"type:uuid;not null;index"`
	Account   Account `gorm:"foreignKey:AccountID;constraint:OnDelete:CASCADE"`
	Type      string  `gorm:"type:text;not null;uniqueIndex:idx_credential_type_secret,priority:1"`
	Secret    string  `gorm:"type:text;not null;uniqueIndex:idx_credential_type_secret,priority:2"`
	CreatedAt time.Time
	UpdatedAt time.Time
}

// Session stores a hashed bearer token for an authenticated account.
type Session struct {
	ID        string  `gorm:"primaryKey;type:uuid;default:uuid_generate_v4()"`
	AccountID string  `gorm:"type:uuid;not null;index"`
	Account   Account `gorm:"foreignKey:AccountID;constraint:OnDelete:CASCADE"`
	TokenHash string  `gorm:"type:text;not null;uniqueIndex"`
	CreatedAt time.Time
	EndsAt    time.Time `gorm:"not null;index"`
}

// OAuthState tracks an in-flight OAuth login handoff in PostgreSQL.
type OAuthState struct {
	State     string    `gorm:"primaryKey;type:text"`
	Phase     string    `gorm:"type:text;not null"`
	Provider  string    `gorm:"type:text;not null"`
	Session   string    `gorm:"type:text"`
	TokenHash string    `gorm:"type:text"`
	AccountID string    `gorm:"type:text"`
	ExpiresAt time.Time `gorm:"not null;index"`
}

// migrate creates the auth tables and case-insensitive username index.
func migrate(db *gorm.DB) error {
	if err := db.AutoMigrate(&Account{}, &Credential{}, &Session{}, &OAuthState{}); err != nil {
		return fmt.Errorf("migrate auth tables: %w", err)
	}

	if err := db.Exec("CREATE UNIQUE INDEX IF NOT EXISTS username_unique ON accounts (lower(username))").Error; err != nil {
		return fmt.Errorf("create username_unique index: %w", err)
	}

	return nil
}
