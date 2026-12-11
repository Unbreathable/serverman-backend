package servers

import (
	"errors"
	"net/http"

	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/internal/objects"
	"github.com/Unbreathable/serverman-backend/backend/routes/servers/filestream"
	"github.com/dgraph-io/badger/v4"
	"github.com/labstack/echo/v4"
)

func download(mgr *filestream.ServerManager) echo.HandlerFunc {
	return func(c echo.Context) error {
		id := c.Param("id")
		if id == "" || len(id) > 100 {
			return localization.ErrInvalidRequest
		}

		key := c.Param("key")
		if key == "" {
			return localization.ErrInvalidRequest
		}

		data, err := mgr.GetOrOpen(id)
		if err != nil {
			return localization.ErrServerError.Base(err)
		}

		r, err := data.Storage.Get(key)
		if err != nil {
			if errors.Is(err, objects.ErrInvalidKey) {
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
}
