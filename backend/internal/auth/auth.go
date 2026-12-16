package auth

import (
	"os"
	"slices"
	"strings"
	"time"
	"uuid"

	"github.com/Liphium/lutil"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/internal/services"
	"github.com/Unbreathable/serverman-backend/backend/util"
	"github.com/dgraph-io/ristretto/v2"
)

var log = lutil.NewLogger("auth")

const (
	challengeDuration = time.Minute * 5
	sessionDuration   = time.Hour * 12 // Re-new on requests
)

// So not just anyone can create an account
var allowedUUIDs = strings.Split(os.Getenv("ALLOWED_UUIDS"), ",")

type Challenge struct {
	Challenge string
	Token     string
	Attempts  int
	created   time.Time
}

type Auth struct {
	srv *services.Services

	// UUID -> *Challenge
	challenges *ristretto.Cache[string, *Challenge]

	// Token -> UUID for sessions
	sessions *ristretto.Cache[string, string]
}

func NewAuth(s *services.Services) *Auth {
	a := &Auth{
		srv: s,
	}

	s.DB.AutoMigrate(&Account{})

	ch, err := ristretto.NewCache[string, *Challenge](nil)
	if err != nil {
		lutil.Fatal(log, "couldn't create cache", "err", err)
	}
	a.challenges = ch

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
	_, err := uuid.Parse(mcUuid)
	if err != nil {
		return nil, localization.ErrInvalidRequest.Base(err)
	}

	// TODO: Actually do some kind of request

	ch := &Challenge{
		Challenge: util.RandomToken(32),
		Token:     util.RandomToken(32),
		created:   time.Now(),
	}
	a.challenges.SetWithTTL(mcUuid, ch, 1, challengeDuration)
	return ch, nil
}

// RedeemChallenge redeems an open challenge for the auth.
func (a *Auth) RedeemChallenge(mcUuid, token string) (string, error) {
	ch, ok := a.challenges.Get(mcUuid)
	if !ok || token != ch.Token {
		return "", localization.ErrAuthForbidden
	}

	ch.Attempts++
	if ch.Attempts >= 5 {
		return "", localization.ErrAuthForbidden
	}

	// TODO: Verify

	return "test-token", nil
}
