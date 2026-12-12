package filestream

import (
	"fmt"

	"github.com/Liphium/neoroute/v2"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/blockbucket"
)

// VersionsAll returns the latest versions of all objects that currently exist.
func VersionsAll(ctx *neoroute.ResCtx[Data, *blockbucket.VersionsSinceResponse]) error {
	data := ctx.Session().Data()
	if !data.Server.ValidateToken(data.OwnToken) {
		return localization.ErrNotYourServer
	}

	versions, _, err := data.Server.VM.LatestVersions()
	if err != nil {
		return fmt.Errorf("get versions: %w", err)
	}

	return ctx.Respond(&blockbucket.VersionsSinceResponse{
		Versions: versions,
	})
}
