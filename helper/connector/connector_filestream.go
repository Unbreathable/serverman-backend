package connector

import (
	client "github.com/Liphium/neoroute/client/sdk/v2"
	"github.com/Liphium/neoroute/client/transporter/websocket/v2"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/blockbucket"
)

var (
	PermSendVersionsAll     = pgo.Perm()
	PermSendVersionsSince   = pgo.Perm()
	PermSendStartHosting    = pgo.Perm()
	PermSendStopHosting     = pgo.Perm()
	PermSendServerReady     = pgo.Perm()
	PermSendBridgeSend      = pgo.Perm()
	PermSendBridgeTerminate = pgo.Perm()
	PermSendBridgeAbort     = pgo.Perm()

	PermOnDisconnected     = pgo.Perm()
	PermOnReconnected      = pgo.Perm()
	PermOnExpired          = pgo.Perm()
	PermOnServerReady      = pgo.Perm()
	PermOnHostingStarted   = pgo.Perm()
	PermOnWelcome          = pgo.Perm()
	PermOnBridgePacket     = pgo.Perm()
	PermOnBridgeTerminated = pgo.Perm()
	PermOnBridgeAborted    = pgo.Perm()
)

type FileStreamConnector struct {
	*websocket.WebSocketTransporter
	client *client.Client
}

func NewFileStreamConnector(config client.Config) *FileStreamConnector {
	c := client.NewClient(config)
	return &FileStreamConnector{
		WebSocketTransporter: websocket.NewWebSocketTransporter(c, websocket.WithReadLimit(-1)),
		client:               c,
	}
}

func (c *FileStreamConnector) SendVersionsAll(options ...func(*client.RequestOptions)) (blockbucket.VersionsSinceResponse, error) {
	pgo.Uses(PermSendVersionsAll)
	return c.client.SendNoRequest[blockbucket.VersionsSinceResponse]("versions_all", options...)
}

func (c *FileStreamConnector) SendVersionsSince(payload blockbucket.VersionsSinceRequest, options ...func(*client.RequestOptions)) (blockbucket.VersionsSinceResponse, error) {
	pgo.Uses(PermSendVersionsSince)
	return c.client.Send[blockbucket.VersionsSinceResponse]("versions_since", &payload, options...)
}

func (c *FileStreamConnector) SendStartHosting(options ...func(*client.RequestOptions)) error {
	pgo.Uses(PermSendStartHosting)
	return c.client.SendOkNoRequest("start_hosting", options...)
}

func (c *FileStreamConnector) SendStopHosting(options ...func(*client.RequestOptions)) error {
	pgo.Uses(PermSendStopHosting)
	return c.client.SendOkNoRequest("stop_hosting", options...)
}

func (c *FileStreamConnector) SendServerReady(options ...func(*client.RequestOptions)) error {
	pgo.Uses(PermSendServerReady)
	return c.client.SendOkNoRequest("server_ready", options...)
}

func (c *FileStreamConnector) SendBridgeSend(payload blockbucket.BridgeSendRequest, options ...func(*client.RequestOptions)) error {
	pgo.Uses(PermSendBridgeSend)
	return c.client.SendNoResponse("bridge_send", &payload, options...)
}

func (c *FileStreamConnector) SendBridgeTerminate(payload blockbucket.BridgeCloseRequest, options ...func(*client.RequestOptions)) error {
	pgo.Uses(PermSendBridgeTerminate)
	return c.client.SendNoResponse("bridge_terminate", &payload, options...)
}

func (c *FileStreamConnector) SendBridgeAbort(payload blockbucket.BridgeAbortedEvent, options ...func(*client.RequestOptions)) error {
	pgo.Uses(PermSendBridgeAbort)
	return c.client.SendNoResponse("bridge_abort", &payload, options...)
}

func (c *FileStreamConnector) OnDisconnected(handler func(c *client.Ctx, data blockbucket.DisconnectedEvent)) {
	pgo.Uses(PermOnDisconnected)
	c.client.Receive("disconnected", handler)
}

func (c *FileStreamConnector) OnReconnected(handler func(c *client.Ctx, data blockbucket.ReconnectedEvent)) {
	pgo.Uses(PermOnReconnected)
	c.client.Receive("reconnected", handler)
}

func (c *FileStreamConnector) OnExpired(handler func(c *client.Ctx, data blockbucket.ExpiredEvent)) {
	pgo.Uses(PermOnExpired)
	c.client.Receive("expired", handler)
}

func (c *FileStreamConnector) OnServerReady(handler func(c *client.Ctx, data blockbucket.ServerReadyEvent)) {
	pgo.Uses(PermOnServerReady)
	c.client.Receive("server_ready", handler)
}

func (c *FileStreamConnector) OnHostingStarted(handler func(c *client.Ctx, data blockbucket.HostingStartedEvent)) {
	pgo.Uses(PermOnHostingStarted)
	c.client.Receive("hosting_started", handler)
}

func (c *FileStreamConnector) OnWelcome(handler func(c *client.Ctx, data blockbucket.WelcomeEvent)) {
	pgo.Uses(PermOnWelcome)
	c.client.Receive("welcome", handler)
}

func (c *FileStreamConnector) OnBridgePacket(handler func(c *client.Ctx, data blockbucket.BridgePacketEvent)) {
	pgo.Uses(PermOnBridgePacket)
	c.client.Receive("bridge_packet", handler)
}

func (c *FileStreamConnector) OnBridgeTerminated(handler func(c *client.Ctx, data blockbucket.BridgeTerminatedEvent)) {
	pgo.Uses(PermOnBridgeTerminated)
	c.client.Receive("bridge_terminated", handler)
}

func (c *FileStreamConnector) OnBridgeAborted(handler func(c *client.Ctx, data blockbucket.BridgeAbortedEvent)) {
	pgo.Uses(PermOnBridgeAborted)
	c.client.Receive("bridge_aborted", handler)
}
