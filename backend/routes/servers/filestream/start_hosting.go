package filestream

import (
	"github.com/Liphium/neoroute/v2"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
)

func StartHosting(ctx *neoroute.OkCtx[Data]) error {
	pgo.Allow(servers.PermServerHostLock, servers.PermBridgeOpen)
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/backend/internal/servers")
	data, err := ensureBridgeAdapter(ctx.Session())
	if err != nil {
		return err
	}

	if !data.Server.Lock(data.OwnToken, data.BridgeAdapter) {
		return localization.ErrNotYourServer
	}
	return ctx.RespondOk()
}
