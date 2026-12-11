package routes

import (
	"net/http"

	"github.com/Unbreathable/serverman-backend/backend/internal"
	"github.com/Unbreathable/serverman-backend/backend/routes/filestream"
	"github.com/labstack/echo/v4"
)

func SetupRoutes(ctx internal.RouteContext, g *echo.Group) {

	// Filestream transporter
	hook, _ := filestream.CreateTransporter()
	g.POST("/filestream", echo.WrapHandler(hook))

	// Health check
	g.GET("/health", func(c echo.Context) error {
		return c.NoContent(http.StatusOK)
	})
}
