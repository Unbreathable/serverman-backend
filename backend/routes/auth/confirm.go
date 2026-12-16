package auth

import (
	"net/http"

	"github.com/labstack/echo/v4"
)

type ConfirmRequest struct {
	UUID  string `json:"uuid"`
	Token string `json:"token"`
}

func confirm(c echo.Context) error {

	return c.JSON(http.StatusOK, "")
}
