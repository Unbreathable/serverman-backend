package filestream

import (
	"fmt"

	"github.com/Liphium/neoroute/v2"
	"github.com/Unbreathable/serverman-backend/blockbucket"
)

// VersionsAll returns the latest versions of all objects that currently exist.
func VersionsAll(ctx *neoroute.ResCtx[Data, *blockbucket.VersionsSinceResponse]) error {
	server := ctx.Session().Data()

	versions, _, err := server.Server.VM.LatestVersions()
	if err != nil {
		return fmt.Errorf("get versions: %w", err)
	}

	return ctx.Respond(&blockbucket.VersionsSinceResponse{
		Versions: versions,
	})
}
