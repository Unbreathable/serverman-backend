package auth

import (
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal"
	"github.com/Unbreathable/serverman-backend/backend/internal/auth"
	"github.com/labstack/echo/v4"
)

func SetupRoutes(ctx internal.RouteContext, g *echo.Group) *auth.Auth {
	pgo.AllowLib("time", "github.com/Liphium/lutil", "github.com/Unbreathable/serverman-backend/backend/internal/auth", "github.com/dgraph-io/ristretto/v2", "github.com/labstack/echo/v4", "gorm.io/gorm", "resty.dev/v3")
	a := auth.NewAuth(ctx.Services)

	g.POST("/challenge", challenge(a))
	g.POST("/confirm", confirm(a))

	return a
}
