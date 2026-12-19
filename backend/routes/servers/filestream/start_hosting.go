package filestream

import (
	"github.com/Liphium/neoroute/v2"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
)

func StartHosting(ctx *neoroute.OkCtx[Data]) error {
	data, err := ensureBridgeAdapter(ctx.Session())
	if err != nil {
		return err
	}

	if !data.Server.Lock(data.OwnToken, data.BridgeAdapter) {
		return localization.ErrNotYourServer
	}
	return ctx.RespondOk()
}
