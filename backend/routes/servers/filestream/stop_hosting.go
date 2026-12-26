package filestream

import (
	"github.com/Liphium/neoroute/v2"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
)

func StopHosting(ctx *neoroute.OkCtx[Data]) error {
	pgo.Allow(servers.PermServerHostLock, servers.PermBridgeClose)
	pgo.AllowLib(
		"sync",
		"github.com/Unbreathable/serverman-backend/backend/internal/servers",
	)
	data := ctx.Session().Data()
	data.Server.Unlock(data.OwnToken)
	return ctx.RespondOk()
}
