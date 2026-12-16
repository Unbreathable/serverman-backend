package util

import (
	"crypto/rand"
	"encoding/base64"
	"os"

	"github.com/labstack/echo/v4"
	"github.com/tinylib/msgp/msgp"
)

// IsDev checks if we're in the dev enviromnet
func IsDev() bool {
	return os.Getenv("ENVIRONMENT") == "dev"
}

// RandomToken returns a cryptographically random URL-safe token of the given length.
func RandomToken(length int) string {
	if length <= 0 {
		return ""
	}
	buf := make([]byte, (length*3+3)/4)
	_, _ = rand.Read(buf)
	return base64.RawURLEncoding.EncodeToString(buf)[:length]
}

// MsgP marshals v as MessagePack and writes it to the Echo response.
func MsgP(c echo.Context, status int, v msgp.Marshaler) error {
	data, err := v.MarshalMsg(nil)
	if err != nil {
		return err
	}
	return c.Blob(status, "application/msgpack", data)
}
