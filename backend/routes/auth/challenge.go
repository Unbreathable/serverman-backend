package auth

import (
	"net/http"

	"github.com/Liphium/pgo"
	iauth "github.com/Unbreathable/serverman-backend/backend/internal/auth"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/labstack/echo/v4"
)

type ChallengeRequest struct {
	UUID string `json:"uuid"`
}

type ChallengeResponse struct {
	Challenge string `json:"challenge"`
	Token     string `json:"token"`
}

func challenge(a *iauth.Auth) echo.HandlerFunc {
	return func(c echo.Context) error {
		pgo.Allow(iauth.PermAuthChallenge, iauth.PermAuthRead)
		pgo.AllowLib("github.com/Unbreathable/serverman-backend/backend/internal/auth", "github.com/Unbreathable/serverman-backend/backend/internal/localization")
		var req ChallengeRequest
		if err := c.Bind(&req); err != nil {
			return localization.ErrInvalidRequest.Base(err)
		}
		if req.UUID == "" {
			return localization.ErrInvalidRequest
		}

		ch, err := a.NewChallenge(req.UUID)
		if err != nil {
			return err
		}

		return c.JSON(http.StatusOK, ChallengeResponse{
			Challenge: ch.Challenge,
			Token:     ch.Token,
		})
	}
}
