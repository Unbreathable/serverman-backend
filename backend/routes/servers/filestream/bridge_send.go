package filestream

import (
	"github.com/Liphium/neoroute/v2"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
	"github.com/Unbreathable/serverman-backend/blockbucket"
)

func SendToBridge(ctx *neoroute.Ctx[Data], req blockbucket.BridgeSendRequest) {
	pgo.Allow(servers.PermBridgeSend)
	pgo.AllowLib(
		"log/slog",
		"sync",
		"github.com/Liphium/neoroute/v2",
		"github.com/Unbreathable/serverman-backend/backend/internal/servers",
	)
	data, err := ensureBridgeAdapter(ctx.Session())
	if err != nil {
		log.Warn("send to bridge: bridge adapter not found", "err", err)
		return
	}

	srv := data.Server
	if srv == nil {
		log.Warn("send to bridge: server is nil")
		return
	}

	if err := srv.SendToBridge(req.ID, ctx.Session().Id(), data.OwnToken, req.Seq, req.Packet, data.BridgeAdapter); err != nil {
		log.Warn("send to bridge: send failed", "err", err)
	}
}
