package auth

import (
	"net/http"
	"strings"

	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
)

var MojangServerURL = "https://sessionserver.mojang.com/session/minecraft"

func (a *Auth) callHasJoined(uuid, username, challenge string) error {
	var body struct {
		ID   string `json:"id"`   // UUID without dashes (permanent account ID)
		Name string `json:"name"` // Canonical username
	}
	res, err := a.client.R().
		SetQueryParams(map[string]string{
			"username": username,
			"serverId": challenge,
		}).
		SetResult(&body).
		Get(MojangServerURL + "/hasJoined")
	if err != nil {
		return err
	}
	if res.StatusCode() != http.StatusOK || body.ID != strings.ReplaceAll(uuid, "-", "") || body.Name != username {
		return localization.ErrAuthForbidden
	}
	return nil
}
