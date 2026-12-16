package internal

import (
	"github.com/Unbreathable/serverman-backend/backend/internal/auth"
	"github.com/Unbreathable/serverman-backend/backend/internal/services"
)

// Thing we can pass around so we only have one parameter instead of 67
type RouteContext struct {
	Auth     *auth.Auth
	Services *services.Services
}
