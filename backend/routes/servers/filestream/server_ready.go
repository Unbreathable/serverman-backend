package filestream

import (
	"github.com/Liphium/neoroute/v2"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
)

func ServerReady(ctx *neoroute.OkCtx[Data]) error {
	pgo.Allow(servers.PermServerReady)
	pgo.AllowLib(
		"crypto/subtle",
		"sync",
		"github.com/Liphium/neoroute/v2",
		"github.com/Unbreathable/serverman-backend/backend/internal/servers",
	)
	data := ctx.Session().Data()
	if !data.Server.MarkReady(data.OwnToken) {
		return localization.ErrNotYourServer
	}
	return ctx.RespondOk()
}
