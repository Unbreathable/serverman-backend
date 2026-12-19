package auth

import (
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
	srv *services.Services

	// UUID -> *Challenge
	challenges *ristretto.Cache[string, *Challenge]

	// Token -> UUID for session storage
	sessions *ristretto.Cache[string, uuid.UUID]
}

func NewAuth(s *services.Services) *Auth {
	a := &Auth{
		srv: s,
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

	// TODO: Actually do some kind of request

	ch := &Challenge{
		UUID:      id,
		Challenge: util.RandomToken(32),
		Token:     util.RandomToken(32),
	}
	a.challenges.SetWithTTL(mcUuid, ch, 1, challengeDuration)
	a.challenges.Wait()
	return ch, nil
}

// RedeemChallenge redeems an open challenge for the auth.
func (a *Auth) RedeemChallenge(mcUuid, challengeToken string) (string, error) {
	ch, ok := a.challenges.Get(mcUuid)
	if !ok || ch.attempts.Add(1) >= 5 {
		return "", localization.ErrAuthForbidden
	}
	if challengeToken != ch.Token {
		return "", localization.ErrAuthForbidden
	}
	a.challenges.Del(mcUuid)

	// TODO: Verify with the MC session API

	var account Account
	if err := a.srv.DB.Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("id = ?", mcUuid).Take(&account).Error; err != nil {
			if !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}

			account = Account{
				ID:       ch.UUID,
				Username: "test-" + util.RandomToken(4), // TODO: Update this
			}
			if err := tx.Create(&account).Error; err != nil {
				return err
			}
		}

		// TODO: Update username if it changed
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

func (a *Auth) IsValidAccount() bool {
	return false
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
