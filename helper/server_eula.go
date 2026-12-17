package main

import "context"

func stateEula(ctx context.Context, d *data, _ ServerState, i input) (ServerState, error) {
	if d.orchestrate.IsEULAAccepted() {
		return StateStarting, nil
	}

	switch i.Action {
	case ActionAccept:

		if err := d.orchestrate.AcceptEULA(); err != nil {
			log.Error("couldn't accept eula", "err", err)
			return StateStopping, nil
		}

		return StateStarting, nil

	case ActionStop:
		return StateStopping, nil
	}

	return StateEula, nil
}
