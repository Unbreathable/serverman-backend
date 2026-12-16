package auth

import (
	"time"
	"uuid"
)

type Account struct {
	ID       uuid.UUID `gorm:"primaryKey;type:uuid"` // Minecraft UUID straight from the thing
	Username string    `gorm:"type:text;not null"`

	CreatedAt time.Time
	UpdatedAt time.Time
}

type Session struct {
	Account uuid.UUID `gorm:"type:uuid"` // Minecraft UUID straight from the thing
	Token   string    `gorm:"type:text;not null"`

	CreatedAt time.Time
	UpdatedAt time.Time
}
