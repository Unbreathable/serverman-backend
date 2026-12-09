package localization

import (
	"errors"

	"github.com/Liphium/lutil"
	"github.com/gofiber/fiber/v2"
)

var log = lutil.NewLogger("localization")

// ContextMap holds optional interpolation parameters for a localized error message.
type ContextMap map[string]any

// basic creates a TranslateError with no context.
func basic(status int, msg string) TranslateError {
	return TranslateError{
		status:  status,
		message: msg,
	}
}

// based creates a TranslateError with context values.
func based(status int, msg string, context ContextMap) TranslateError {
	return TranslateError{
		status:  status,
		message: msg,
		context: context,
	}
}

var _ error = TranslateError{}

// TranslateError is a user-facing error carrying a localization key, HTTP status, optional context, and an optional underlying cause.
type TranslateError struct {
	status  int
	message string
	context ContextMap
	base    error
}

// Base attaches the underlying error for logging without exposing it to the client.
func (t TranslateError) Base(base error) TranslateError {
	t.base = base
	return t
}

// WithContext attaches interpolation context to the error.
func (t TranslateError) WithContext(context ContextMap) TranslateError {
	t.context = context
	return t
}

// Status returns the HTTP status code for this error.
func (t TranslateError) Status() int {
	if t.status == 0 {
		return fiber.StatusInternalServerError
	}
	return t.status
}

// Message returns the localization key.
func (t TranslateError) Message() string {
	return t.message
}

// Context returns the optional interpolation context.
func (t TranslateError) Context() ContextMap {
	return t.context
}

func (t TranslateError) Error() string {
	if t.base != nil {
		return t.message + ": " + t.base.Error()
	}
	return t.message
}

// Unwrap returns the underlying error.
func (t TranslateError) Unwrap() error {
	return t.base
}

// Is matches another TranslateError by its localization key so errors.Is works even after Base or WithContext.
func (t TranslateError) Is(target error) bool {
	other, ok := target.(TranslateError)
	if !ok {
		return false
	}
	return t.message == other.message
}

type errorResponse struct {
	Error   string     `json:"error"`
	Context ContextMap `json:"context,omitempty"`
}

// ErrorHandler is a Fiber ErrorHandler that serializes TranslateErrors and hides unexpected internal errors.
func ErrorHandler(c *fiber.Ctx, err error) error {
	if tErr, ok := errors.AsType[TranslateError](err); ok {
		if tErr.Status() >= fiber.StatusInternalServerError {
			log.Error("Request failed", "path", c.Path(), "error", tErr.Message(), "cause", tErr.Unwrap())
		}
		return c.Status(tErr.Status()).JSON(errorResponse{
			Error:   tErr.Message(),
			Context: tErr.Context(),
		})
	}

	if fErr, ok := errors.AsType[*fiber.Error](err); ok {
		if fErr.Code == fiber.StatusNotFound {
			return c.Status(fiber.StatusNotFound).JSON(errorResponse{
				Error: ErrNotFound.Message(),
			})
		}
		return c.Status(fErr.Code).JSON(errorResponse{
			Error: ErrInvalidRequest.Message(),
		})
	}

	log.Error("Unhandled request error", "path", c.Path(), "err", err)
	return c.Status(ErrServerError.Status()).JSON(errorResponse{
		Error: ErrServerError.Message(),
	})
}
