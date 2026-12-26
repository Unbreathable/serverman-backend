package objects

import (
	"io"
	"net/http"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/labstack/echo/v4"
)

const maxBatchGetRequestBody = 1 << 20 // 1 MiB for key list

func batchGet(c echo.Context) error {
	pgo.Allow(blockbucket.PermStorageRead)
	pgo.AllowLib(
		"io",
		"net/http",
		"log/slog",
		"github.com/labstack/echo/v4",
		"github.com/Unbreathable/serverman-backend/blockbucket",
	)
	server := getServer(c)

	body := http.MaxBytesReader(c.Response(), c.Request().Body, maxBatchGetRequestBody)
	defer body.Close()

	raw, err := io.ReadAll(body)
	if err != nil {
		return localization.ErrInvalidRequest
	}

	var req blockbucket.BatchGetRequest
	if _, err := req.UnmarshalMsg(raw); err != nil {
		return localization.ErrInvalidRequest
	}
	if len(req.Keys) == 0 || len(req.Keys) > blockbucket.MaxBatchKeys {
		return localization.ErrInvalidRequest
	}

	log.Info("batch_get", "keys", len(req.Keys))
	c.Response().Header().Set(echo.HeaderContentType, "application/octet-stream")
	c.Response().WriteHeader(http.StatusOK)

	return server.Storage.GetStream(req.Keys, c.Response())
}
