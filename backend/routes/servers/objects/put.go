package objects

import (
	"errors"
	"io"
	"net/http"

	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/util"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/labstack/echo/v4"
	"github.com/zeebo/xxh3"
)

func putObject(c echo.Context) error {
	key := c.Param("*")
	hash := c.Request().Header.Get("Object-Hash")
	if hash == "" {
		return localization.ErrInvalidRequest
	}
	server := getServer(c)

	// We don't want the object doing weird shit
	unlock := server.ObjectLock(key)
	defer unlock()

	// Read only as many bytes as we want and put them in there
	body := http.MaxBytesReader(c.Response(), c.Request().Body, blockbucket.MaxFileSize)
	defer body.Close()

	hasher := xxh3.New()
	size, err := server.Storage.Put(blockbucket.CompleteBlobKey(key), io.TeeReader(body, hasher))
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return localization.ErrFileSizeLimit(blockbucket.MaxFileSize).Base(err)
		}
		return err
	}

	currentHash := blockbucket.HashFromHasher(hasher)
	if currentHash != hash {
		_ = server.Storage.Delete(blockbucket.CompleteBlobKey(key))
		return localization.ErrHashMismatch
	}
	v, err := server.VM.Create(key, blockbucket.HashFromHasher(hasher), size)
	if err != nil {
		_ = server.Storage.Delete(blockbucket.CompleteBlobKey(key))
		return err
	}

	return util.MsgP(c, http.StatusOK, &v)
}
