package servers

import (
	"os"
	"path/filepath"
	"uuid"

	"github.com/Liphium/lutil"
	websocket_transporter "github.com/Liphium/neoroute/transporter/websocket/v2"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal"
	"github.com/Unbreathable/serverman-backend/backend/internal/auth"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
	"github.com/Unbreathable/serverman-backend/backend/routes/servers/filestream"
	"github.com/Unbreathable/serverman-backend/backend/routes/servers/objects"
	"github.com/labstack/echo/v4"
)

var log = lutil.NewLogger("servers")

func SetupRoutes(ctx internal.RouteContext, g *echo.Group) *websocket_transporter.Transporter[filestream.Data] {
	pgo.AllowLib(
		"internal/abi",
		"os",
		"path/filepath",
		"sync",
		"github.com/Liphium/lutil",
		"github.com/Liphium/neoroute/v2",
		"github.com/Unbreathable/serverman-backend/backend/internal/auth",
		"github.com/Unbreathable/serverman-backend/backend/internal/servers",
		"github.com/Unbreathable/serverman-backend/backend/routes/servers/filestream",
		"github.com/Unbreathable/serverman-backend/backend/routes/servers/objects",
		"github.com/labstack/echo/v4",
		"gorm.io/gorm",
	)

	// Mount the filestream transporter
	dataDir, err := filepath.Abs(os.Getenv("DATA_DIRECTORY"))
	if err != nil {
		lutil.Fatal(log, "data directory not found", "dir", os.Getenv("DATA_DIRECTORY"))
	}

	mgr := servers.NewServerManager(ctx.Services, dataDir)
	hook, transporter := filestream.CreateTransporter(mgr, ctx.Auth)

	g.Any("/filestream", echo.WrapHandler(hook))

	// Mount the object routes
	objects.SetupRoutes(ctx, mgr, g.Group("/:id/objects"))

	// Server management routes
	s := g.Group("", ctx.Auth.Middleware())
	s.GET("", listServers(mgr))
	s.POST("", createServer(mgr))

	sId := s.Group("/:id", func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			pgo.AllowLib("github.com/Unbreathable/serverman-backend/backend/internal/auth", "github.com/Unbreathable/serverman-backend/backend/internal/localization", "gorm.io/gorm", "net/http", "uuid")
			id, err := uuid.Parse(c.Param("id"))
			if err != nil {
				return localization.ErrInvalidRequest.Base(err)
			}

			if err := mgr.Services.DB.
				WithContext(c.Request().Context()).
				Where("server_id = ? AND account_id = ?", id, auth.AccountUUID(c)).
				First(&servers.ServerMember{}).Error; err != nil {
				return localization.ErrAuthForbidden
			}

			return next(c)
		}
	})

	sId.GET("", getServer(mgr))
	sId.DELETE("", deleteServer(mgr))
	sId.POST("/members", addMember(mgr))
	sId.DELETE("/members/:memberId", removeMember(mgr))

	return transporter
}
