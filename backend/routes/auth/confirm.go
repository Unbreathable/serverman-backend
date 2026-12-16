package auth

import (
	"net/http"

	"github.com/Unbreathable/serverman-backend/backend/internal/auth"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/labstack/echo/v4"
)

type ConfirmRequest struct {
	UUID  string `json:"uuid"`
	Token string `json:"token"`
}

type ConfirmResponse struct {
	Token string `json:"token"`
}

func confirm(a *auth.Auth) echo.HandlerFunc {
	return func(c echo.Context) error {
		var req ConfirmRequest
		if err := c.Bind(&req); err != nil {
			return localization.ErrInvalidRequest.Base(err)
		}
		if req.UUID == "" || req.Token == "" {
			return localization.ErrInvalidRequest
		}

		token, err := a.RedeemChallenge(req.UUID, req.Token)
		if err != nil {
			return err
		}

		return c.JSON(http.StatusOK, ConfirmResponse{
			Token: token,
		})
	}
}
