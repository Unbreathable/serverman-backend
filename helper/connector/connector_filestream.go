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
		WebSocketTransporter: websocket.NewWebSocketTransporter(c),
		client:               c,
	}
}

func (c *FileStreamConnector) SendVersionsAll(options ...func(*client.RequestOptions)) (blockbucket.VersionsSinceResponse, error) {
	return c.client.SendNoRequest[blockbucket.VersionsSinceResponse]("versions_all", options...)
}

func (c *FileStreamConnector) SendVersionsSince(payload blockbucket.VersionsSinceRequest, options ...func(*client.RequestOptions)) (blockbucket.VersionsSinceResponse, error) {
	return c.client.Send[blockbucket.VersionsSinceResponse]("versions_since", &payload, options...)
}
