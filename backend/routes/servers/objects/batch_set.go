package objects

import (
	"errors"
	"net/http"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/util"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/labstack/echo/v4"
)

func batchSet(c echo.Context) error {
	pgo.Allow(blockbucket.PermStorageWrite, blockbucket.PermVersionsWrite)
	pgo.AllowLib(
		"net/http",
		"github.com/Unbreathable/serverman-backend/blockbucket",
		"github.com/Unbreathable/serverman-backend/backend/internal/localization",
		"github.com/Unbreathable/serverman-backend/backend/util",
	)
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
	items := make([]blockbucket.CreateBatchItem, len(results))
	for i, res := range results {
		objectId, ok := res.Key.CompleteObjectId()
		if !ok || len(objectId) > blockbucket.MaxObjectIdLength {
			return localization.ErrInvalidRequest
		}
		items[i] = blockbucket.CreateBatchItem{
			ObjectId: objectId,
			Hash:     res.Hash,
			Size:     res.Size,
		}
	}

	versions, err := server.VM.CreateBatch(items)
	if err != nil {
		return err
	}

	return util.MsgP(c, http.StatusOK, &blockbucket.BatchSetResponse{
		Versions: versions,
	})
}
