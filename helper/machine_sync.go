package main

import (
	"context"
	"fmt"
)

// This is the state where we synchronize and do hash verification, although all of that really happens in the syncers.
func stateSync(_ context.Context, d *data, _ ServerState, _ input) (ServerState, error) {
	sync1, err := NewNotificationSyncer()
	if err != nil {
		return StateError, fmt.Errorf("NewNotificationSyncer: %w", err)
	}
	d.syncers = []Syncer{sync1}

	d.syncCtx, d.syncCancel = context.WithCancel(d.ctx)
	d.syncErr = make(chan error, len(d.syncers))

	for _, s := range d.syncers {
		errCh, err := s.Start(d.syncCtx, d.versions)
		if err != nil {
			d.syncCancel()
			return StateError, fmt.Errorf("start syncer: %w", err)
		}

		if errCh != nil {
			go func(ch <-chan error) {
				if err := <-ch; err != nil {
					select {
					case d.syncErr <- err:
					default:
					}
				}
			}(errCh)
		}
	}

	return StateStarting, nil
}
