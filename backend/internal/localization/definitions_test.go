package localization_test

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

func TestTranslateErrorIsAndUnwrap(t *testing.T) {
	cause := errors.New("upstream timeout")
	err := localization.ErrAuthForbidden.Base(cause)

	require.True(t, errors.Is(err, localization.ErrAuthForbidden))
	require.True(t, errors.Is(err, cause))
	require.False(t, errors.Is(err, localization.ErrInvalidRequest))
}

func TestErrorHandler(t *testing.T) {
	e := echo.New()
	e.HTTPErrorHandler = localization.EchoErrorHandler

	e.GET("/localized", func(c echo.Context) error {
		return localization.ErrAuthForbidden.WithContext(localization.ContextMap{"username": "julian"})
	})
	e.GET("/internal", func(c echo.Context) error {
		return errors.New("secret db error")
	})

	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/localized", nil))
	require.Equal(t, http.StatusConflict, rec.Code)

	var body map[string]any
	require.NoError(t, json.NewDecoder(rec.Body).Decode(&body))
	require.Equal(t, "auth.username_taken", body["error"])
	require.Equal(t, map[string]any{"username": "julian"}, body["context"])

	rec = httptest.NewRecorder()
	e.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/internal", nil))
	require.Equal(t, http.StatusInternalServerError, rec.Code)

	body = nil
	require.NoError(t, json.NewDecoder(rec.Body).Decode(&body))
	require.Equal(t, "server.error", body["error"])
	require.NotContains(t, body, "context")

	rec = httptest.NewRecorder()
	e.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/missing", nil))
	require.Equal(t, http.StatusNotFound, rec.Code)

	body = nil
	require.NoError(t, json.NewDecoder(rec.Body).Decode(&body))
	require.Equal(t, "request.not_found", body["error"])
}
