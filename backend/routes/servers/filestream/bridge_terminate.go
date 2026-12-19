package filestream

import (
	"github.com/Liphium/neoroute/v2"
	"github.com/Unbreathable/serverman-backend/blockbucket"
)

func TerminateBridge(ctx *neoroute.Ctx[Data], req blockbucket.BridgeCloseRequest) {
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
