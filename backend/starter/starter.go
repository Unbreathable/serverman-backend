package starter

import (
	"net"
	"os"

	"github.com/Liphium/lutil"
	"github.com/Liphium/magic/v4"
	"github.com/Unbreathable/serverman-backend/backend/internal/auth"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/internal/services"
	"github.com/gofiber/fiber/v2"
)

var log = lutil.NewLogger("starter")

// Start connects application services and serves the Fiber HTTP app.
func Start() {
	svcs := services.Connect()

	_, err := auth.New(svcs, auth.NewGitHubProvider)
	if err != nil {
		lutil.Fatal(log, "Could not initialize auth service", "err", err)
		return
	}

	app := fiber.New(fiber.Config{
		DisableStartupMessage: true,
		ErrorHandler:          localization.ErrorHandler,
	})

	app.Get("/health", func(c *fiber.Ctx) error {
		return c.SendStatus(fiber.StatusOK)
	})

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	addr := net.JoinHostPort(os.Getenv("LISTEN"), port)
	served := make(chan error, 1)
	go func() {
		served <- app.Listen(addr)
	}()

	log.Info("Started listening", "address", addr)
	magic.AppStarted()

	if err := <-served; err != nil {
		lutil.Fatal(log, "HTTP server stopped", "err", err)
	}
}
