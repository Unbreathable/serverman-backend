package filestream

import (
	"fmt"

	"github.com/Liphium/neoroute/v2"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/blockbucket"
)

// VersionsSince returns all versions of objects that have been created since a given sequence number.
func VersionsSince(ctx *neoroute.ResCtx[Data, *blockbucket.VersionsSinceResponse], req blockbucket.VersionsSinceRequest) error {
	pgo.Allow(blockbucket.PermVersionsRead)
	pgo.AllowLib(
		"crypto/subtle",
		"sync",
		"github.com/Unbreathable/serverman-backend/backend/internal/servers",
		"github.com/Unbreathable/serverman-backend/blockbucket",
	)
	data := ctx.Session().Data()
	if !data.Server.ValidateToken(data.OwnToken) {
		return localization.ErrNotYourServer
	}

	versions, err := data.Server.VM.Since(req.Since)
	if err != nil {
		return fmt.Errorf("failed to get versions since %d: %w", req.Since, err)
	}

	return ctx.Respond(&blockbucket.VersionsSinceResponse{
		Versions: versions,
	})
}
