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
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/backend/routes/auth", "github.com/Unbreathable/serverman-backend/backend/routes/servers", "github.com/labstack/echo/v4")

	// Auth routes
	ctx.Auth = auth.SetupRoutes(ctx, g.Group("/auth"))

	// Server routes (filestream WebSocket transporter + HTTP blob download)
	servers.SetupRoutes(ctx, g.Group("/servers"))

	// Health check
	g.GET("/health", func(c echo.Context) error {
		return c.NoContent(http.StatusOK)
	})
}
