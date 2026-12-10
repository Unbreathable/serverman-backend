package services

import (
	"fmt"
	"os"

	"github.com/Liphium/lutil"
	"gorm.io/gorm"
)

var log = lutil.NewLogger("services")

// Services owns the clients for one application instance.
type Services struct {
	DB *gorm.DB
}

// Connect creates and checks a fresh set of service clients.
func Connect() *Services {
	return &Services{DB: newPostgresDB()}
}

// requiredEnv reads a required service setting and fails before making requests if absent.
func requiredEnv(name string) string {
	value := os.Getenv(name)
	if value == "" {
		panic(fmt.Sprintf("missing environment variable %s", name))
	}

	return value
}
