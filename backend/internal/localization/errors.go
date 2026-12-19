package localization

import "net/http"

// Basic errors for common request and server failures.
var (
	ErrServerError    = basic(http.StatusInternalServerError, "server.error")
	ErrInvalidRequest = basic(http.StatusBadRequest, "request.invalid")
	ErrNotFound       = basic(http.StatusNotFound, "request.not_found")
)

// Auth errors.
var (
	ErrAuthForbidden = basic(http.StatusForbidden, "auth.forbidden")
)

// Server errors.
func ErrFileSizeLimit(sizeLimit int64) TranslateError {
	return based(http.StatusRequestEntityTooLarge, "server.file_size_limit", ContextMap{"sizeLimit": sizeLimit})
}
func ErrServerAmountLimit(limit int64) TranslateError {
	return based(http.StatusRequestEntityTooLarge, "server.amount_limit", ContextMap{"limit": limit})
}

var (
	ErrNotYourServer   = basic(http.StatusForbidden, "server.not_your_server")
	ErrAccountNotFound = basic(http.StatusNotFound, "server.account_not_found")
	ErrHashMismatch    = basic(http.StatusBadRequest, "server.hash_mismatch")
)

// Bridge errors
var (
	ErrBridgeForbidden = basic(http.StatusForbidden, "bridge.forbidden")
)
