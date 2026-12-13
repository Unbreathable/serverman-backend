package orchestrate

import "context"

type Syncer interface {
	// Start sets up monitoring and leaves the background worker running until ctx is canceled.
	// Returns an error if startup fails; otherwise returns a channel that receives a fatal
	// runtime error (or closes cleanly when ctx is canceled).
	Start(ctx context.Context) (<-chan error, error)

	// Flush immediately submits any pending/debounced changes to the uploader.
	Flush(ctx context.Context) error
}
