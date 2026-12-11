package internal

import (
	"github.com/Unbreathable/serverman-backend/backend/internal/services"
)

// Thing we can pass around so we only have one parameter instead of 67
type RouteContext struct {
	Services *services.Services
}
