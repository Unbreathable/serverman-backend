package localization

import "github.com/gofiber/fiber/v2"

// Basic errors for common request and server failures.
var (
	ErrServerError    = basic(fiber.StatusInternalServerError, "server.error")
	ErrInvalidRequest = basic(fiber.StatusBadRequest, "request.invalid")
	ErrNotFound       = basic(fiber.StatusNotFound, "request.not_found")
)

// Auth errors.
var (
	ErrInvalidSignIn       = basic(fiber.StatusUnauthorized, "auth.invalid_sign_in")
	ErrProvider            = basic(fiber.StatusBadGateway, "auth.provider_error")
	ErrAccountNotFound     = basic(fiber.StatusNotFound, "auth.account_not_found")
	ErrSessionNotFound     = basic(fiber.StatusUnauthorized, "auth.session_not_found")
	ErrUsernameTaken       = basic(fiber.StatusConflict, "auth.username_taken")
	ErrInvalidUsername     = basic(fiber.StatusBadRequest, "auth.invalid_username")
	ErrProviderAlreadyUsed = basic(fiber.StatusConflict, "auth.provider_already_used")
	ErrProviderNotLinked   = basic(fiber.StatusNotFound, "auth.provider_not_linked")
	ErrCannotUnlinkLast    = basic(fiber.StatusBadRequest, "auth.cannot_unlink_last_provider")
)
