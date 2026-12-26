package objects

import (
	"errors"
	"net/http"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/dgraph-io/badger/v4"
	"github.com/labstack/echo/v4"
)

func getObject(c echo.Context) error {
	pgo.Allow(blockbucket.PermStorageRead)
	pgo.AllowLib(
		"github.com/Unbreathable/serverman-backend/blockbucket",
		"github.com/Unbreathable/serverman-backend/backend/internal/localization",
	)
	key := blockbucket.BlobKey(c.Param("*"))
	server := getServer(c)

	r, err := server.Storage.Get(key)
	if err != nil {
		if errors.Is(err, blockbucket.ErrInvalidKey) {
			return localization.ErrInvalidRequest
		}
		if errors.Is(err, badger.ErrKeyNotFound) {
			return localization.ErrNotFound
		}
		return localization.ErrServerError.Base(err)
	}
	defer r.Close()

	return c.Stream(http.StatusOK, "application/octet-stream", r)
}
