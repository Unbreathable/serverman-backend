package objects

import (
	"errors"
	"io"
	"net/http"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/util"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/labstack/echo/v4"
	"github.com/zeebo/xxh3"
)

func putObject(c echo.Context) error {
	pgo.Allow(blockbucket.PermStorageWrite, blockbucket.PermStorageDelete, blockbucket.PermVersionsWrite)
	pgo.AllowLib(
		"io",
		"net/http",
		"sync",
		"github.com/Unbreathable/serverman-backend/backend/internal/servers",
		"github.com/Unbreathable/serverman-backend/backend/internal/localization",
		"github.com/Unbreathable/serverman-backend/backend/util",
		"github.com/Unbreathable/serverman-backend/blockbucket",
		"github.com/zeebo/xxh3",
	)
	objectId := blockbucket.ObjectId(c.Param("*"))
	hash := c.Request().Header.Get("Object-Hash")
	if hash == "" {
		return localization.ErrInvalidRequest
	}
	server := getServer(c)

	// We don't want the object doing weird shit
	unlock := server.ObjectLock(string(objectId))
	defer unlock()

	// Read only as many bytes as we want and put them in there
	body := http.MaxBytesReader(c.Response(), c.Request().Body, blockbucket.MaxFileSize)
	defer body.Close()

	hasher := xxh3.New()
	size, err := server.Storage.Put(objectId.CompleteKey(), io.TeeReader(body, hasher))
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return localization.ErrFileSizeLimit(blockbucket.MaxFileSize).Base(err)
		}
		return err
	}

	currentHash := blockbucket.HashFromHasher(hasher)
	if currentHash != hash {
		_ = server.Storage.Delete(objectId.CompleteKey())
		return localization.ErrHashMismatch
	}
	v, err := server.VM.Create(objectId, blockbucket.HashFromHasher(hasher), size)
	if err != nil {
		_ = server.Storage.Delete(objectId.CompleteKey())
		return err
	}

	return util.MsgP(c, http.StatusOK, &v)
}
