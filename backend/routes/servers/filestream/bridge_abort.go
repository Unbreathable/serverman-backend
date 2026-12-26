package filestream

import (
	"github.com/Liphium/neoroute/v2"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
	"github.com/Unbreathable/serverman-backend/blockbucket"
)

func AbortBridge(ctx *neoroute.Ctx[Data], req blockbucket.BridgeAbortedEvent) {
	pgo.Allow(servers.PermBridgeAbort)
	pgo.AllowLib(
		"sync",
		"log/slog",
		"github.com/Liphium/neoroute/v2",
		"github.com/Unbreathable/serverman-backend/backend/internal/servers",
	)
	data := ctx.Session().Data()
	if data.Server == nil {
		return
	}

	if err := data.Server.AbortBridgeConn(ctx.Session().Id()); err != nil {
		log.Warn("abort bridge conn failed", "err", err)
	}
}
