package localization_test

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/gofiber/fiber/v2"
	"github.com/stretchr/testify/require"
)

func TestTranslateErrorIsAndUnwrap(t *testing.T) {
	cause := errors.New("upstream timeout")
	err := localization.ErrProvider.Base(cause)

	require.True(t, errors.Is(err, localization.ErrProvider))
	require.True(t, errors.Is(err, cause))
	require.False(t, errors.Is(err, localization.ErrInvalidSignIn))
}

func TestErrorHandler(t *testing.T) {
	app := fiber.New(fiber.Config{
		ErrorHandler: localization.ErrorHandler,
	})

	app.Get("/localized", func(c *fiber.Ctx) error {
		return localization.ErrUsernameTaken.WithContext(localization.ContextMap{"username": "julian"})
	})
	app.Get("/internal", func(c *fiber.Ctx) error {
		return errors.New("secret db error")
	})

	resp, err := app.Test(httptest.NewRequest(http.MethodGet, "/localized", nil))
	require.NoError(t, err)
	require.Equal(t, fiber.StatusConflict, resp.StatusCode)

	var body map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	require.Equal(t, "auth.username_taken", body["error"])
	require.Equal(t, map[string]any{"username": "julian"}, body["context"])

	resp, err = app.Test(httptest.NewRequest(http.MethodGet, "/internal", nil))
	require.NoError(t, err)
	require.Equal(t, fiber.StatusInternalServerError, resp.StatusCode)

	body = nil
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	require.Equal(t, "server.error", body["error"])
	require.NotContains(t, body, "context")
}
