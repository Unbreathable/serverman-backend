package objects

import (
	"strings"

	"github.com/Liphium/lutil"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/labstack/echo/v4"
)

var log = lutil.NewLogger("objects")

func SetupRoutes(ctx internal.RouteContext, serverMan *servers.ServerManager, g *echo.Group) {
	pgo.AllowLib("github.com/labstack/echo/v4")

	// Middleware for only letting the user currently owning the server synchronize
	g.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			serverId := c.Param("id")
			if serverId == "" {
				return localization.ErrInvalidRequest
			}
			if strings.HasSuffix(c.Path(), "/*") {
				key := c.Param("*")
				if key == "" || len(key) > blockbucket.MaxObjectIdLength {
					return localization.ErrInvalidRequest
				}
			}
			token := c.Request().Header.Get("Server-Token")
			if token == "" {
				return localization.ErrInvalidRequest
			}
			server, ok := serverMan.Get(serverId)
			if !ok {
				return localization.ErrInvalidRequest
			}
			if !server.ValidateToken(token) {
				return localization.ErrNotYourServer
			}

			c.Set("server", server)
			return next(c)
		}
	})

	g.POST("/batch_get", batchGet)
	g.POST("/batch_set", batchSet)
	g.GET("/*", getObject)
	g.PUT("/*", putObject)
	g.PATCH("/*", patchObject)
	g.DELETE("/*", deleteObject)
}

func getServer(c echo.Context) *servers.Server {
	return c.Get("server").(*servers.Server)
}
