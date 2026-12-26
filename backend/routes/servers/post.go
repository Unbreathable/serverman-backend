package servers

import (
	"net/http"
	"strings"
	"time"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal/auth"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
	"github.com/labstack/echo/v4"
	"gorm.io/gorm"
)

type CreateServerRequest struct {
	Name string `json:"name"`
}

func createServer(mgr *servers.ServerManager) echo.HandlerFunc {
	return func(c echo.Context) error {
		pgo.AllowLib("github.com/Unbreathable/serverman-backend/backend/internal/auth", "github.com/Unbreathable/serverman-backend/backend/internal/localization", "gorm.io/gorm", "net/http")
		var req CreateServerRequest
		if err := c.Bind(&req); err != nil {
			return localization.ErrInvalidRequest.Base(err)
		}
		name := strings.TrimSpace(req.Name)
		if name == "" || len(name) > 100 {
			return localization.ErrInvalidRequest
		}

		accountID := auth.AccountUUID(c)

		var server servers.ServerRecord
		if err := mgr.Services.DB.WithContext(c.Request().Context()).Transaction(func(tx *gorm.DB) error {
			pgo.AllowLib("github.com/Unbreathable/serverman-backend/backend/internal/localization", "gorm.io/gorm", "time")
			var count int64
			if err := tx.Model(&servers.ServerMember{}).
				Where("account_id = ?", accountID).
				Count(&count).Error; err != nil {
				return err
			}
			if count >= servers.AccountServerLimit {
				return localization.ErrServerAmountLimit(servers.AccountServerLimit)
			}

			server = servers.ServerRecord{
				Name:    name,
				OwnerID: accountID,
			}
			if err := tx.Create(&server).Error; err != nil {
				return err
			}

			return tx.Create(&servers.ServerMember{
				ServerID:   server.ID,
				AccountID:  accountID,
				LastJoined: time.Now(),
			}).Error
		}); err != nil {
			return err
		}

		return c.JSON(http.StatusOK, server)
	}
}
