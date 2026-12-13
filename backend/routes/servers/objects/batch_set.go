package objects

import (
	"errors"
	"net/http"
	"strings"

	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/util"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/labstack/echo/v4"
)

func batchSet(c echo.Context) error {
	server := getServer(c)

	body := http.MaxBytesReader(c.Response(), c.Request().Body, blockbucket.MaxFileSize)
	defer body.Close()

	results, err := server.Storage.PutStream(body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return localization.ErrFileSizeLimit(blockbucket.MaxFileSize).Base(err)
		}
		if errors.Is(err, blockbucket.ErrInvalidKey) {
			return localization.ErrInvalidRequest
		}
		return err
	}

	// Convert complete:<objectId> storage keys to objectIds for version history.
	for i := range results {
		objectId, ok := strings.CutPrefix(results[i].Key, blockbucket.PrefixComplete)
		if !ok || objectId == "" || len(objectId) > blockbucket.MaxObjectIdLength {
			return localization.ErrInvalidRequest
		}
		results[i].Key = objectId
	}

	versions, err := server.VM.CreateBatch(results)
	if err != nil {
		return err
	}

	return util.MsgP(c, http.StatusOK, &blockbucket.BatchSetResponse{
		Versions: versions,
	})
}
