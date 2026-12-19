package connector

import (
	client "github.com/Liphium/neoroute/client/sdk/v2"
	"github.com/Liphium/neoroute/client/transporter/websocket/v2"
	"github.com/Unbreathable/serverman-backend/blockbucket"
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
	return c.client.SendNoRequest[blockbucket.VersionsSinceResponse]("versions_all", options...)
}

func (c *FileStreamConnector) SendVersionsSince(payload blockbucket.VersionsSinceRequest, options ...func(*client.RequestOptions)) (blockbucket.VersionsSinceResponse, error) {
	return c.client.Send[blockbucket.VersionsSinceResponse]("versions_since", &payload, options...)
}

func (c *FileStreamConnector) SendStartHosting(options ...func(*client.RequestOptions)) error {
	return c.client.SendOkNoRequest("start_hosting", options...)
}

func (c *FileStreamConnector) SendStopHosting(options ...func(*client.RequestOptions)) error {
	return c.client.SendOkNoRequest("stop_hosting", options...)
}

func (c *FileStreamConnector) SendServerReady(options ...func(*client.RequestOptions)) error {
	return c.client.SendOkNoRequest("server_ready", options...)
}

func (c *FileStreamConnector) SendBridgeSend(payload blockbucket.BridgeSendRequest, options ...func(*client.RequestOptions)) error {
	return c.client.SendNoResponse("bridge_send", &payload, options...)
}

func (c *FileStreamConnector) SendBridgeTerminate(payload blockbucket.BridgeCloseRequest, options ...func(*client.RequestOptions)) error {
	return c.client.SendNoResponse("bridge_terminate", &payload, options...)
}

func (c *FileStreamConnector) SendBridgeAbort(payload blockbucket.BridgeAbortedEvent, options ...func(*client.RequestOptions)) error {
	return c.client.SendNoResponse("bridge_abort", &payload, options...)
}

func (c *FileStreamConnector) OnDisconnected(handler func(c *client.Ctx, data blockbucket.DisconnectedEvent)) {
	c.client.Receive("disconnected", handler)
}

func (c *FileStreamConnector) OnReconnected(handler func(c *client.Ctx, data blockbucket.ReconnectedEvent)) {
	c.client.Receive("reconnected", handler)
}

func (c *FileStreamConnector) OnExpired(handler func(c *client.Ctx, data blockbucket.ExpiredEvent)) {
	c.client.Receive("expired", handler)
}

func (c *FileStreamConnector) OnServerReady(handler func(c *client.Ctx, data blockbucket.ServerReadyEvent)) {
	c.client.Receive("server_ready", handler)
}

func (c *FileStreamConnector) OnHostingStarted(handler func(c *client.Ctx, data blockbucket.HostingStartedEvent)) {
	c.client.Receive("hosting_started", handler)
}

func (c *FileStreamConnector) OnWelcome(handler func(c *client.Ctx, data blockbucket.WelcomeEvent)) {
	c.client.Receive("welcome", handler)
}

func (c *FileStreamConnector) OnBridgePacket(handler func(c *client.Ctx, data blockbucket.BridgePacketEvent)) {
	c.client.Receive("bridge_packet", handler)
}

func (c *FileStreamConnector) OnBridgeTerminated(handler func(c *client.Ctx, data blockbucket.BridgeTerminatedEvent)) {
	c.client.Receive("bridge_terminated", handler)
}

func (c *FileStreamConnector) OnBridgeAborted(handler func(c *client.Ctx, data blockbucket.BridgeAbortedEvent)) {
	c.client.Receive("bridge_aborted", handler)
}
