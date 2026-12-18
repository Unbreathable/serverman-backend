package orchestrate

import "context"

// How often the syncers should attempt to re-upload
const syncMaxUploadRetries = 3

type Syncer interface {
	// Start sets up monitoring and leaves the background worker running until ctx is canceled.
	//
	// If there is a fatal error in the syncer after a maximum of syncUploadRetries retries, onError should be called.
	Start(ctx context.Context, onError func(error)) error

	// Flush immediately submits any pending/debounced changes to the uploader.
	Flush(ctx context.Context) error
}
