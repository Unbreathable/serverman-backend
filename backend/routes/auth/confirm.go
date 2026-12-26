package auth

import (
	"net/http"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal/auth"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/labstack/echo/v4"
)

type ConfirmRequest struct {
	UUID     string `json:"uuid"`
	Username string `json:"username"`
	Token    string `json:"token"`
}

type ConfirmResponse struct {
	Token string `json:"token"`
}

func confirm(a *auth.Auth) echo.HandlerFunc {
	return func(c echo.Context) error {
		pgo.Allow(auth.PermAuthChallenge)
		pgo.AllowLib("crypto/rand", "os", "sync/atomic", "time", "github.com/Unbreathable/serverman-backend/backend/internal/auth", "github.com/Unbreathable/serverman-backend/backend/internal/localization", "github.com/Unbreathable/serverman-backend/backend/util", "github.com/dgraph-io/ristretto/v2", "gorm.io/gorm", "resty.dev/v3")
		var req ConfirmRequest
		if err := c.Bind(&req); err != nil {
			return localization.ErrInvalidRequest.Base(err)
		}
		if req.UUID == "" || req.Token == "" || req.Username == "" {
			return localization.ErrInvalidRequest
		}

		token, err := a.RedeemChallenge(req.UUID, req.Username, req.Token)
		if err != nil {
			return err
		}

		return c.JSON(http.StatusOK, ConfirmResponse{
			Token: token,
		})
	}
}
