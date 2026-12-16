package servers

import (
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
	"github.com/labstack/echo/v4"
)

func deleteServer(mgr *servers.ServerManager) echo.HandlerFunc {
	return func(c echo.Context) error {
		return nil
	}
}
