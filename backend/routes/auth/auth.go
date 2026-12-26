package auth

import (
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal"
	"github.com/Unbreathable/serverman-backend/backend/internal/auth"
	"github.com/labstack/echo/v4"
)

func SetupRoutes(ctx internal.RouteContext, g *echo.Group) *auth.Auth {
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/backend/internal/auth", "github.com/labstack/echo/v4")
	a := auth.NewAuth(ctx.Services)

	g.POST("/challenge", challenge(a))
	g.POST("/confirm", confirm(a))

	return a
}
