package localization

import (
	"errors"
	"net/http"

	"github.com/Liphium/pgo"
	"github.com/labstack/echo/v4"
)

// EchoErrorHandler is an Echo HTTPErrorHandler that serializes TranslateErrors and hides unexpected internal errors.
func EchoErrorHandler(err error, c echo.Context) {
	pgo.AllowLib("log/slog")
	if c.Response().Committed {
		return
	}

	if tErr, ok := errors.AsType[TranslateError](err); ok {
		if tErr.Status() >= http.StatusInternalServerError {
			log.Error("Request failed", "path", c.Path(), "error", tErr.Message(), "cause", tErr.Unwrap())
		}
		sendError(c, tErr.Status(), errorResponse{
			Error:   tErr.Message(),
			Context: tErr.Context(),
		})
		return
	}

	if hErr, ok := errors.AsType[*echo.HTTPError](err); ok {
		if hErr.Code == http.StatusNotFound {
			sendError(c, http.StatusNotFound, errorResponse{
				Error: ErrNotFound.Message(),
			})
			return
		}
		sendError(c, hErr.Code, errorResponse{
			Error: ErrInvalidRequest.Message(),
		})
		return
	}

	log.Error("Unhandled request error", "path", c.Path(), "err", err)
	sendError(c, ErrServerError.Status(), errorResponse{
		Error: ErrServerError.Message(),
	})
}

func sendError(c echo.Context, status int, resp errorResponse) {
	pgo.AllowLib("log/slog")
	if err := c.JSON(status, resp); err != nil {
		log.Error("Failed to write error response", "path", c.Path(), "err", err)
	}
}
