package filestream

import (
	"github.com/Liphium/neoroute/v2"
	"github.com/Unbreathable/serverman-backend/blockbucket"
)

func AbortBridge(ctx *neoroute.Ctx[Data], req blockbucket.BridgeAbortedEvent) {
	data := ctx.Session().Data()
	if data.Server == nil {
		return
	}

	if err := data.Server.AbortBridgeConn(ctx.Session().Id()); err != nil {
		log.Warn("abort bridge conn failed", "err", err)
	}
}
