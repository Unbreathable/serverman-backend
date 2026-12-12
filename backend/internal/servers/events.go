package servers

import (
	"github.com/Liphium/neoroute/v2"
	"github.com/Unbreathable/serverman-backend/blockbucket"
)

var (
	ServerEvents = neoroute.NewEventRegistry()

	CreateDisconnectedEvent = ServerEvents.Register[blockbucket.DisconnectedEvent]("disconnected")
	CreateReconnectedEvent  = ServerEvents.Register[blockbucket.ReconnectedEvent]("reconnected")
	CreateExpiredEvent        = ServerEvents.Register[blockbucket.ExpiredEvent]("expired")
	CreateTokenGeneratedEvent = ServerEvents.Register[blockbucket.TokenGeneratedEvent]("token_generated")
	CreateWelcomeEvent        = ServerEvents.Register[blockbucket.WelcomeEvent]("welcome")
)
