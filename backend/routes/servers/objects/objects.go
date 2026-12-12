package objects

import (
	"github.com/Liphium/lutil"
	"github.com/Unbreathable/serverman-backend/backend/internal"
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
	"github.com/labstack/echo/v4"
)

var log = lutil.NewLogger("objects")

func SetupRoutes(ctx internal.RouteContext, serverMan *servers.ServerManager, g *echo.Group) {
	g.GET("/*", get(serverMan))
	g.PUT("/*", put(serverMan))
}
