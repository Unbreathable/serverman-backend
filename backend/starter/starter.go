package starter

import (
	"net"
	"os"
	"time"

	"github.com/Liphium/lutil"
	"github.com/Liphium/magic/v4"
	"github.com/Liphium/neoroute/v2/neoschema"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/internal/services"
	"github.com/Unbreathable/serverman-backend/backend/routes"
	"github.com/Unbreathable/serverman-backend/backend/routes/servers/filestream"
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
)

var log = lutil.NewLogger("starter")

// Start connects application services and serves the Echo HTTP app.
func Start() {
	pgo.AllowLib(
		"internal/abi",
		"log/slog",
		"net",
		"os",
		"path/filepath",
		"sync",
		"time",
		"github.com/Liphium/lutil",
		"github.com/Liphium/magic/v4",
		"github.com/Liphium/neoroute/v2",
		"github.com/Liphium/neoroute/v2/neoschema",
		"github.com/Unbreathable/serverman-backend/backend/internal/auth",
		"github.com/Unbreathable/serverman-backend/backend/internal/servers",
		"github.com/Unbreathable/serverman-backend/backend/internal/services",
		"github.com/Unbreathable/serverman-backend/backend/routes",
		"github.com/Unbreathable/serverman-backend/backend/routes/auth",
		"github.com/Unbreathable/serverman-backend/backend/routes/servers",
		"github.com/Unbreathable/serverman-backend/backend/routes/servers/filestream",
		"github.com/Unbreathable/serverman-backend/backend/routes/servers/objects",
		"github.com/dgraph-io/ristretto/v2",
		"github.com/labstack/echo/v4",
		"github.com/labstack/echo/v4/middleware",
		"gorm.io/driver/postgres",
		"gorm.io/gorm",
		"resty.dev/v3",
	)
	doSchemaGeneration()
	svcs := services.Connect()

	// Create the actual app
	e := echo.New()
	e.HideBanner = true
	e.HidePort = true
	e.HTTPErrorHandler = localization.EchoErrorHandler
	e.Use(middleware.CORS())
	e.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			pgo.AllowLib("log/slog", "time")
			start := time.Now()
			err := next(c)
			log.Info("http", "method", c.Request().Method, "path", c.Request().URL.Path, "status", c.Response().Status, "bytes", c.Response().Size, "dur", time.Since(start))
			return err
		}
	})

	ctx := internal.RouteContext{
		Services: svcs,
	}

	// Create the general group for the entire API
	rootGroup := e.Group("")
	routes.SetupRoutes(ctx, rootGroup)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	addr := net.JoinHostPort(os.Getenv("LISTEN"), port)
	served := make(chan error, 1)
	go func() {
		pgo.AllowLib("github.com/labstack/echo/v4")
		served <- e.Start(addr)
	}()

	log.Info("Started listening", "address", addr)
	magic.AppStarted()

	if err := <-served; err != nil {
		lutil.Fatal(log, "HTTP server stopped", "err", err)
	}
}

// doSchemaGeneration generates the schema for Neoroute and exits or just does nothing basically.
func doSchemaGeneration() {
	pgo.AllowLib(
		"internal/abi",
		"sync",
		"github.com/Liphium/neoroute/v2",
		"github.com/Liphium/neoroute/v2/neoschema",
		"github.com/Unbreathable/serverman-backend/backend/routes/servers/filestream",
	)
	_, transporter := filestream.CreateTransporter(nil, nil)

	g := neoschema.NewGenerator()
	g.Transporter("fileStream", transporter)

	g.PrintIfDesired()
}
