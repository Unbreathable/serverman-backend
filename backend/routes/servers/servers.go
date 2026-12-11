package servers

import (
	"os"
	"path/filepath"

	"github.com/Liphium/lutil"
	websocket_transporter "github.com/Liphium/neoroute/transporter/websocket/v2"
	"github.com/Unbreathable/serverman-backend/backend/routes/servers/filestream"
	"github.com/labstack/echo/v4"
)

var log = lutil.NewLogger("servers")

func SetupRoutes(g *echo.Group) *websocket_transporter.Transporter[filestream.Data] {
	dataDir, err := filepath.Abs(os.Getenv("DATA_DIRECTORY"))
	if err != nil {
		lutil.Fatal(log, "data directory not found", "dir", os.Getenv("DATA_DIRECTORY"))
	}

	mgr := filestream.NewServerManager(dataDir)
	hook, transporter := filestream.CreateTransporter(mgr)

	g.Any("/filestream", echo.WrapHandler(hook))
	g.GET("/:id/download/:key", download(mgr))

	return transporter
}
