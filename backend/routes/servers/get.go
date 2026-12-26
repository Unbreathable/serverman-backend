package servers

import (
	"errors"
	"net/http"
	"uuid"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal/auth"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
	"github.com/labstack/echo/v4"
	"gorm.io/gorm"
)

type GetServerResponse struct {
	servers.ServerRecord
	Members []servers.ServerMember `json:"members"`
}

func getServer(mgr *servers.ServerManager) echo.HandlerFunc {
	return func(c echo.Context) error {
		pgo.AllowLib("github.com/Unbreathable/serverman-backend/backend/internal/auth", "github.com/Unbreathable/serverman-backend/backend/internal/localization", "gorm.io/gorm", "net/http", "uuid")
		id, err := uuid.Parse(c.Param("id"))
		if err != nil {
			return localization.ErrInvalidRequest.Base(err)
		}

		var record servers.ServerRecord
		if err := mgr.Services.DB.
			WithContext(c.Request().Context()).
			Joins("JOIN server_members ON server_members.server_id = servers.id").
			Where("servers.id = ? AND server_members.account_id = ?", id, auth.AccountUUID(c)).
			Take(&record).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return localization.ErrNotFound
			}
			return err
		}

		var members []servers.ServerMember
		if err := mgr.Services.DB.
			WithContext(c.Request().Context()).
			Joins("Account").
			Where("server_members.server_id = ?", id).
			Find(&members).Error; err != nil {
			return err
		}

		return c.JSON(http.StatusOK, GetServerResponse{
			ServerRecord: record,
			Members:      members,
		})
	}
}
