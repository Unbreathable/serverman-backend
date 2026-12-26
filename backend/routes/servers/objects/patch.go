package objects

import (
	"errors"
	"net/http"
	"strings"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/util"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/labstack/echo/v4"
)

func patchObject(c echo.Context) error {
	pgo.Allow(blockbucket.PermStorageRead, blockbucket.PermStorageWrite, blockbucket.PermStorageDelete, blockbucket.PermVersionsWrite)
	pgo.AllowLib(
		"crypto/rand",
		"net/http",
		"sync",
		"github.com/Unbreathable/serverman-backend/backend/internal/servers",
		"github.com/Unbreathable/serverman-backend/backend/internal/localization",
		"github.com/Unbreathable/serverman-backend/backend/util",
		"github.com/Unbreathable/serverman-backend/blockbucket",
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
	body := http.MaxBytesReader(c.Response(), c.Request().Body, blockbucket.MaxPatchSize)
	defer body.Close()

	// Verify the object exists and generate patch id
	ok, err := server.Storage.Exists(objectId.CompleteKey())
	if err != nil || !ok {
		return localization.ErrInvalidRequest
	}
	var patchId string
	for {
		patchId = util.RandomToken(10)
		exists, err := server.Storage.Exists(objectId.PatchKey(patchId))
		if err != nil {
			return localization.ErrServerError.Base(err)
		}
		if !exists {
			break
		}
	}

	// 1. Write the new patch into storage
	patchKey := objectId.PatchKey(patchId)
	_, err = server.Storage.Put(patchKey, body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return localization.ErrFileSizeLimit(blockbucket.MaxPatchSize).Base(err)
		}
		return err
	}

	// 2. Patch on top of existing storage
	size, err := blockbucket.ApplyPatch(server.Storage, objectId.CompleteKey(), patchKey, hash)
	if err != nil {
		_ = server.Storage.Delete(patchKey)
		if strings.Contains(err.Error(), "hash mismatch") {
			return localization.ErrInvalidRequest.Base(err)
		}
		return err
	}

	// 3. Commit in version history
	v, err := server.VM.Update(objectId, patchId, hash, size)
	if err != nil {
		_ = server.Storage.Delete(patchKey)
		return err
	}

	return util.MsgP(c, http.StatusOK, &v)
}
