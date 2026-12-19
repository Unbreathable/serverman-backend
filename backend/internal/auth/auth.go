package auth

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/Liphium/lutil"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/internal/services"
	"github.com/Unbreathable/serverman-backend/backend/util"
	"github.com/dgraph-io/ristretto/v2"
	"github.com/labstack/echo/v4"
	"gorm.io/gorm"
	"resty.dev/v3"
)

var log = lutil.NewLogger("auth")

const (
	challengeDuration = time.Minute * 5
	sessionDuration   = time.Hour * 12
)

// So not just anyone can create an account
var allowedUUIDs = strings.Split(os.Getenv("ALLOWED_UUIDS"), ",")

type Challenge struct {
	UUID      uuid.UUID
	Challenge string
	Token     string
	attempts  atomic.Int32
}

type Auth struct {
	client *resty.Client
	srv    *services.Services

	// UUID -> *Challenge
	challenges *ristretto.Cache[string, *Challenge]

	// Token -> UUID for session storage
	sessions *ristretto.Cache[string, uuid.UUID]
}

func NewAuth(s *services.Services) *Auth {
	a := &Auth{
		srv:    s,
		client: resty.New(),
	}

	s.DB.AutoMigrate(&Account{})

	ch, err := ristretto.NewCache(&ristretto.Config[string, *Challenge]{
		NumCounters:        1e4,
		MaxCost:            1 << 16,
		BufferItems:        64,
		IgnoreInternalCost: true,
	})
	if err != nil {
		lutil.Fatal(log, "couldn't create challenge cache", "err", err)
	}
	a.challenges = ch

	sess, err := ristretto.NewCache(&ristretto.Config[string, uuid.UUID]{
		NumCounters:        1e5,
		MaxCost:            1 << 18,
		BufferItems:        64,
		IgnoreInternalCost: true,
	})
	if err != nil {
		lutil.Fatal(log, "couldn't create session cache", "err", err)
	}
	a.sessions = sess

	return a
}

func IsUUIDAllowed(uuid string) bool {
	return util.IsDev() || slices.Contains(allowedUUIDs, uuid)
}

// NewChallenge creates a new challenge for logging in with a Minecraft account
func (a *Auth) NewChallenge(mcUuid string) (*Challenge, error) {
	if !IsUUIDAllowed(mcUuid) {
		return nil, localization.ErrAuthForbidden
	}
	id, err := uuid.Parse(mcUuid)
	if err != nil {
		return nil, localization.ErrInvalidRequest.Base(err)
	}

	// This is specifically in the format Mojang expects
	b := make([]byte, 16) // 32 hex chars (128 bits of entropy)
	_, _ = rand.Read(b)
	challenge := hex.EncodeToString(b)

	ch := &Challenge{
		UUID:      id,
		Challenge: challenge,
		Token:     util.RandomToken(32),
	}
	a.challenges.SetWithTTL(mcUuid, ch, 1, challengeDuration)
	a.challenges.Wait()
	return ch, nil
}

// RedeemChallenge redeems an open challenge for the auth.
func (a *Auth) RedeemChallenge(mcUuid, mcUsername, challengeToken string) (string, error) {
	ch, ok := a.challenges.Get(mcUuid)
	if !ok || ch.attempts.Add(1) >= 5 {
		return "", localization.ErrAuthForbidden
	}
	if challengeToken != ch.Token {
		return "", localization.ErrAuthForbidden
	}
	a.challenges.Del(mcUuid)

	if err := a.callHasJoined(mcUuid, mcUsername, ch.Challenge); err != nil {
		return "", err
	}

	var account Account
	if err := a.srv.DB.Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("id = ?", mcUuid).Take(&account).Error; err != nil {
			if !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}

			account = Account{
				ID:       ch.UUID,
				Username: mcUsername,
			}
			if err := tx.Create(&account).Error; err != nil {
				return err
			}
		}

		if account.Username != mcUsername {
			return tx.Model(&Account{}).Where("id = ?", mcUuid).Update("username", mcUsername).Error
		}
		return nil
	}); err != nil {
		return "", err
	}

	// Create a new session
	token := util.RandomToken(64)
	a.sessions.SetWithTTL(token, ch.UUID, 1, sessionDuration)
	a.sessions.Wait()

	return token, nil
}

func (a *Auth) IsValidAccount(token string) (uuid.UUID, error) {
	id, ok := a.sessions.Get(token)
	if !ok {
		return uuid.Nil(), localization.ErrAuthForbidden
	}
	a.sessions.SetWithTTL(token, id, 1, sessionDuration)

	return id, nil
}

func (a *Auth) Middleware() echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			auth := c.Request().Header.Get("Authorization")
			if auth == "" {
				return localization.ErrAuthForbidden
			}
			token := strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))

			id, ok := a.sessions.Get(token)
			if !ok {
				return localization.ErrAuthForbidden
			}
			a.sessions.SetWithTTL(token, id, 1, sessionDuration)
			c.Set("uuid", id)

			return next(c)
		}
	}
}

func AccountUUID(c echo.Context) uuid.UUID {
	return c.Get("uuid").(uuid.UUID)
}
