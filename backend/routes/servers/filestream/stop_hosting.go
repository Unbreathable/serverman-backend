package filestream

import (
	"github.com/Liphium/neoroute/v2"
)

func StopHosting(ctx *neoroute.Ctx[Data]) {
	_ = ctx.Session().Data()

	return
}
