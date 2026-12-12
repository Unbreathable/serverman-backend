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

func patchObject(c echo.Context) error {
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
	body := http.MaxBytesReader(c.Response(), c.Request().Body, blockbucket.MaxPatchSize)
	defer body.Close()

	// Verify the object exists and generate patch id
	ok, err := server.Storage.Exists(blockbucket.CompleteBlobKey(key))
	if err != nil || !ok {
		return localization.ErrInvalidRequest
	}
	var patchId string
	for {
		patchId = util.RandomToken(10)
		exists, err := server.Storage.Exists(blockbucket.PatchBlobKey(key, patchId))
		if err != nil {
			return localization.ErrServerError.Base(err)
		}
		if !exists {
			break
		}
	}

	// 1. Write the new patch into storage
	_, err = server.Storage.Put(blockbucket.PatchBlobKey(key, patchId), body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return localization.ErrFileSizeLimit(blockbucket.MaxPatchSize).Base(err)
		}
		return err
	}

	// 2. Patch on top of existing storage
	size, err := blockbucket.ApplyPatch(server.Storage, blockbucket.CompleteBlobKey(key), blockbucket.PatchBlobKey(key, patchId), hash)
	if err != nil {
		_ = server.Storage.Delete(blockbucket.PatchBlobKey(key, patchId))
		if strings.Contains(err.Error(), "hash mismatch") {
			return localization.ErrInvalidRequest.Base(err)
		}
		return err
	}

	// 3. Commit in version history
	v, err := server.VM.Update(key, patchId, hash, size)
	if err != nil {
		_ = server.Storage.Delete(blockbucket.PatchBlobKey(key, patchId))
		return err
	}

	return util.MsgP(c, http.StatusOK, &v)
}
