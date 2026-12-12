package filestream

import (
	"github.com/Liphium/neoroute/v2"
)

func StopHosting(ctx *neoroute.OkCtx[Data]) error {
	data := ctx.Session().Data()
	data.Server.Unlock(data.OwnToken)
	return ctx.RespondOk()
}
