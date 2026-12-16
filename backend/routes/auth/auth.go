package auth

import (
	"github.com/Unbreathable/serverman-backend/backend/internal/services"
	"github.com/labstack/echo/v4"
)

func SetupRoutes(services *services.Services, g *echo.Group) {
	g.POST("/confirm", confirm)
}
