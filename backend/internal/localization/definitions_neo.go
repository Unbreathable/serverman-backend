package localization

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/Liphium/neoroute/v2"
)

// NeoErrorHandler returns a Neoroute ErrorHandler that returns localized error keys for TranslateErrors and hides unexpected internal errors.
func NeoErrorHandler[D any](logger *slog.Logger) func(err error, c *neoroute.Ctx[D]) string {
	return func(err error, c *neoroute.Ctx[D]) string {
		if tErr, ok := errors.AsType[TranslateError](err); ok {
			if tErr.Status() >= http.StatusInternalServerError {
				logger.Error("Request failed", "route", c.Route(), "error", tErr.Message(), "cause", tErr.Unwrap())
			}
			return tErr.Message()
		}

		logger.Error("Unhandled request error", "route", c.Route(), "err", err)
		return ErrServerError.Message()
	}
}
