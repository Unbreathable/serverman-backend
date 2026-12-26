package filestream

import (
	"github.com/Liphium/neoroute/v2"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
	"github.com/Unbreathable/serverman-backend/blockbucket"
)

func TerminateBridge(ctx *neoroute.Ctx[Data], req blockbucket.BridgeCloseRequest) {
	pgo.Allow(servers.PermBridgeTerminate)
	pgo.AllowLib(
		"sync",
		"log/slog",
		"github.com/Liphium/neoroute/v2",
		"github.com/Unbreathable/serverman-backend/backend/internal/servers",
	)
	data := ctx.Session().Data()

	srv := data.Server
	if srv == nil {
		log.Warn("bridge close: server is nil")
		return
	}

	if err := srv.TerminateBridgeConn(data.OwnToken, req.ID); err != nil {
		log.Warn("terminate bridge conn failed", "err", err)
	}
}
