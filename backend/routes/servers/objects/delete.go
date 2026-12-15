package objects

import (
	"errors"
	"net/http"

	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/util"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/labstack/echo/v4"
)

func deleteObject(c echo.Context) error {
	objectId := blockbucket.ObjectId(c.Param("*"))
	server := getServer(c)

	unlock := server.ObjectLock(string(objectId))
	defer unlock()

	v, err := server.VM.Delete(objectId)
	if err != nil {
		if errors.Is(err, blockbucket.ErrNotFound) {
			return localization.ErrNotFound
		}
		return err
	}

	_ = server.Storage.Delete(objectId.CompleteKey())

	return util.MsgP(c, http.StatusOK, &v)
}
