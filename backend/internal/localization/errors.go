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
	ErrInvalidSignIn       = basic(http.StatusUnauthorized, "auth.invalid_sign_in")
	ErrProvider            = basic(http.StatusBadGateway, "auth.provider_error")
	ErrAccountNotFound     = basic(http.StatusNotFound, "auth.account_not_found")
	ErrSessionNotFound     = basic(http.StatusUnauthorized, "auth.session_not_found")
	ErrUsernameTaken       = basic(http.StatusConflict, "auth.username_taken")
	ErrInvalidUsername     = basic(http.StatusBadRequest, "auth.invalid_username")
	ErrProviderAlreadyUsed = basic(http.StatusConflict, "auth.provider_already_used")
	ErrProviderNotLinked   = basic(http.StatusNotFound, "auth.provider_not_linked")
	ErrCannotUnlinkLast    = basic(http.StatusBadRequest, "auth.cannot_unlink_last_provider")
)

// Server errors.
func ErrFileSizeLimit(sizeLimit int64) TranslateError {
	return based(http.StatusRequestEntityTooLarge, "server.file_size_limit", ContextMap{"sizeLimit": sizeLimit})
}

var (
	ErrNotYourServer = basic(http.StatusForbidden, "server.not_your_server")
	ErrHashMismatch  = basic(http.StatusBadRequest, "server.hash_mismatch")
)
