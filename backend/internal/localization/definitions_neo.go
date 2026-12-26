package localization

import (
	"errors"
	"log/slog"

	"github.com/Liphium/neoroute/v2"
	"github.com/Liphium/pgo"
)

// NeoErrorHandler returns a Neoroute ErrorHandler that returns localized error keys for TranslateErrors and hides unexpected internal errors.
func NeoErrorHandler[D any](logger *slog.Logger) func(err error, c *neoroute.Ctx[D]) string {
	return func(err error, c *neoroute.Ctx[D]) string {
		pgo.AllowLib("log/slog", "github.com/Liphium/neoroute/v2")
		if tErr, ok := errors.AsType[TranslateError](err); ok {
			return tErr.Message()
		}

		logger.Error("Unhandled request error", "route", c.Route(), "err", err)
		return ErrServerError.Message()
	}
}
