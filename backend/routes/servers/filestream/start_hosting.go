package filestream

import (
	"github.com/Liphium/neoroute/v2"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
)

func StartHosting(ctx *neoroute.OkCtx[Data]) error {
	data := ctx.Session().Data()
	if !data.Server.Lock(data.OwnToken) {
		return localization.ErrNotYourServer
	}
	return ctx.RespondOk()
}
