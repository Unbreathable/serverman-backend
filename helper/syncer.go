package main

import (
	"context"

	"github.com/Unbreathable/serverman-backend/blockbucket"
)

type Syncer interface {
	// Start sets up monitoring, completes initial sync against the newly received versions delta, and leaves the background worker running until ctx is canceled.
	//
	// Returns an error if initial sync fails; otherwise returns a channel that receives a fatal runtime error (or closes cleanly when ctx is canceled).
	Start(ctx context.Context, versions []blockbucket.Version) (<-chan error, error)
}
