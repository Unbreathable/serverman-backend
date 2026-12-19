package servers

import (
	"github.com/Liphium/neoroute/v2"
	"github.com/Unbreathable/serverman-backend/blockbucket"
)

var (
	ServerEvents = neoroute.NewEventRegistry()

	CreateDisconnectedEvent     = ServerEvents.Register[blockbucket.DisconnectedEvent]("disconnected")
	CreateReconnectedEvent      = ServerEvents.Register[blockbucket.ReconnectedEvent]("reconnected")
	CreateExpiredEvent          = ServerEvents.Register[blockbucket.ExpiredEvent]("expired")
	CreateServerReadyEvent      = ServerEvents.Register[blockbucket.ServerReadyEvent]("server_ready")
	CreateHostingStartedEvent   = ServerEvents.Register[blockbucket.HostingStartedEvent]("hosting_started")
	CreateWelcomeEvent          = ServerEvents.Register[blockbucket.WelcomeEvent]("welcome")
	CreateBridgePacketEvent     = ServerEvents.Register[*blockbucket.BridgePacketEvent]("bridge_packet")
	CreateBridgeTerminatedEvent = ServerEvents.Register[blockbucket.BridgeTerminatedEvent]("bridge_terminated")
	CreateBridgeAbortedEvent    = ServerEvents.Register[blockbucket.BridgeAbortedEvent]("bridge_aborted")
)
