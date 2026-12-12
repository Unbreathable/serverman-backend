package objects

import (
	"errors"
	"net/http"

	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/labstack/echo/v4"
)

func put(mgr *servers.ServerManager) echo.HandlerFunc {
	return func(c echo.Context) error {
		id := c.Param("id")
		if id == "" || len(id) > 100 {
			return localization.ErrInvalidRequest
		}

		key := c.Param("*")
		if key == "" {
			return localization.ErrInvalidRequest
		}

		data, err := mgr.GetOrOpen(id)
		if err != nil {
			return localization.ErrServerError.Base(err)
		}

		// Read only as many bytes as we want and put them in there
		body := http.MaxBytesReader(c.Response(), c.Request().Body, blockbucket.MaxFileSize)
		defer body.Close()
		if err := data.Storage.Put(key, body); err != nil {
			if errors.Is(err, &http.MaxBytesError{}) {
				return localization.ErrFileSizeLimit(blockbucket.MaxFileSize).Base(err)
			}
			return localization.ErrServerError.Base(err)
		}

		// TODO: Version history save

		return nil
	}
}
