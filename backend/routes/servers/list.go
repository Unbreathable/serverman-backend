package servers

import (
	"net/http"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal/auth"
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
	"github.com/labstack/echo/v4"
)

func listServers(mgr *servers.ServerManager) echo.HandlerFunc {
	return func(c echo.Context) error {
		pgo.AllowLib("github.com/Unbreathable/serverman-backend/backend/internal/auth", "gorm.io/gorm", "net/http")
		var records []servers.ServerRecord
		if err := mgr.Services.DB.
			WithContext(c.Request().Context()).
			Joins("JOIN server_members ON server_members.server_id = servers.id").
			Where("server_members.account_id = ?", auth.AccountUUID(c)).
			Order("server_members.last_joined DESC").
			Find(&records).Error; err != nil {
			return err
		}

		return c.JSON(http.StatusOK, records)
	}
}
