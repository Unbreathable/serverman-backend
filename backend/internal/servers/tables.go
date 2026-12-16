package servers

import (
	"time"

	"github.com/Unbreathable/serverman-backend/backend/internal/auth"
	"github.com/google/uuid"
)

type ServerRecord struct {
	ID      uuid.UUID `gorm:"primaryKey;type:uuid;default:uuid_generate_v4()"`
	Name    string    `gorm:"type:text;not null"`
	OwnerID uuid.UUID `gorm:"type:uuid;not null;index"`

	CreatedAt time.Time
	UpdatedAt time.Time
}

func (ServerRecord) TableName() string {
	return "servers"
}

type ServerMember struct {
	ServerID   uuid.UUID `gorm:"primaryKey;type:uuid"`
	AccountID  uuid.UUID `gorm:"primaryKey;type:uuid;index"`
	LastJoined time.Time `gorm:"not null"`

	Server  ServerRecord `gorm:"foreignKey:ServerID;constraint:OnDelete:CASCADE"`
	Account auth.Account `gorm:"foreignKey:AccountID;constraint:OnDelete:CASCADE"`

	CreatedAt time.Time
}
