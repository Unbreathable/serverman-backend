package starter

import (
	"net"
	"net/http"
	"os"

	"github.com/Liphium/lutil"
	"github.com/Liphium/magic/v4"
	"github.com/Unbreathable/serverman-backend/backend/internal/auth"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/internal/services"
	"github.com/labstack/echo/v4"
)

var log = lutil.NewLogger("starter")

// Start connects application services and serves the Echo HTTP app.
func Start() {
	svcs := services.Connect()

	_, err := auth.New(svcs, auth.NewGitHubProvider)
	if err != nil {
		lutil.Fatal(log, "Could not initialize auth service", "err", err)
		return
	}

	e := echo.New()
	e.HideBanner = true
	e.HidePort = true
	e.HTTPErrorHandler = localization.ErrorHandler

	e.GET("/health", func(c echo.Context) error {
		return c.NoContent(http.StatusOK)
	})

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	addr := net.JoinHostPort(os.Getenv("LISTEN"), port)
	served := make(chan error, 1)
	go func() {
		served <- e.Start(addr)
	}()

	log.Info("Started listening", "address", addr)
	magic.AppStarted()

	if err := <-served; err != nil {
		lutil.Fatal(log, "HTTP server stopped", "err", err)
	}
}
