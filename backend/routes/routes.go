package routes

import (
	"net/http"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal"
	"github.com/Unbreathable/serverman-backend/backend/routes/auth"
	"github.com/Unbreathable/serverman-backend/backend/routes/servers"
	"github.com/labstack/echo/v4"
)

func SetupRoutes(ctx internal.RouteContext, g *echo.Group) {
	pgo.AllowLib(
		"internal/abi",
		"os",
		"path/filepath",
		"sync",
		"time",
		"github.com/Liphium/lutil",
		"github.com/Liphium/neoroute/v2",
		"github.com/Unbreathable/serverman-backend/backend/internal/auth",
		"github.com/Unbreathable/serverman-backend/backend/internal/servers",
		"github.com/Unbreathable/serverman-backend/backend/routes/auth",
		"github.com/Unbreathable/serverman-backend/backend/routes/servers",
		"github.com/Unbreathable/serverman-backend/backend/routes/servers/filestream",
		"github.com/Unbreathable/serverman-backend/backend/routes/servers/objects",
		"github.com/dgraph-io/ristretto/v2",
		"github.com/labstack/echo/v4",
		"gorm.io/gorm",
		"resty.dev/v3",
	)

	// Auth routes
	ctx.Auth = auth.SetupRoutes(ctx, g.Group("/auth"))

	// Server routes (filestream WebSocket transporter + HTTP blob download)
	servers.SetupRoutes(ctx, g.Group("/servers"))

	// Health check
	g.GET("/health", func(c echo.Context) error {
		return c.NoContent(http.StatusOK)
	})
}
