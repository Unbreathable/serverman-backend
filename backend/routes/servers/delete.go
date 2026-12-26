package servers

import (
	"net/http"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/labstack/echo/v4"
)

func deleteServer(mgr *servers.ServerManager) echo.HandlerFunc {
	return func(c echo.Context) error {
		pgo.Allow(blockbucket.PermStorageClose, blockbucket.PermVersionsClose, servers.PermServerDelete, servers.PermBridgeClose)
		pgo.AllowLib("github.com/Unbreathable/serverman-backend/backend/internal/auth", "github.com/Unbreathable/serverman-backend/backend/internal/servers", "gorm.io/gorm", "log/slog", "net/http", "sync", "uuid")
		member, err := checkMember(mgr, c)
		if err != nil {
			return err
		}

		if err := mgr.Services.DB.
			WithContext(c.Request().Context()).
			Where("id = ?", member.ServerID).
			Delete(&servers.ServerRecord{}).Error; err != nil {
			return err
		}

		server, ok := mgr.Get(member.ServerID.String())
		if ok {
			server.Close()
		}
		if err := mgr.Delete(member.ServerID.String()); err != nil {
			log.Error("couldn't delete server dir", "err", err, "s", member.ServerID.String())
		}

		return c.NoContent(http.StatusOK)
	}
}
