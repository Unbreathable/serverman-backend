package servers

import (
	"os"
	"path/filepath"

	"github.com/Liphium/lutil"
	websocket_transporter "github.com/Liphium/neoroute/transporter/websocket/v2"
	"github.com/Unbreathable/serverman-backend/backend/internal"
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
	"github.com/Unbreathable/serverman-backend/backend/routes/servers/filestream"
	"github.com/Unbreathable/serverman-backend/backend/routes/servers/objects"
	"github.com/labstack/echo/v4"
)

var log = lutil.NewLogger("servers")

func SetupRoutes(ctx internal.RouteContext, g *echo.Group) *websocket_transporter.Transporter[filestream.Data] {

	// Mount the filestream transporter
	dataDir, err := filepath.Abs(os.Getenv("DATA_DIRECTORY"))
	if err != nil {
		lutil.Fatal(log, "data directory not found", "dir", os.Getenv("DATA_DIRECTORY"))
	}

	mgr := servers.NewServerManager(ctx.Services, dataDir)
	hook, transporter := filestream.CreateTransporter(mgr)

	g.Any("/filestream", echo.WrapHandler(hook))

	// Server management routes
	g.GET("", listServers(mgr))
	g.GET("/:id", getServer(mgr))
	g.DELETE("/:id", deleteServer(mgr))
	g.POST("/:id/members", addMember(mgr))
	g.DELETE("/:id/members/:memberId", removeMember(mgr))

	// Mount the object routes
	objects.SetupRoutes(ctx, mgr, g.Group("/:id/objects"))

	return transporter
}
