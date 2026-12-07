package services

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
)

// Redis key prefixes, without the separator before the record identifier.
const (
	PrefixAccounts      = "account"
	PrefixAuthProviders = "auth:provider"
	PrefixAuthUsernames = "auth:username"
	PrefixAuthOAuth     = "auth:oauth"
	PrefixAuthSessions  = "auth:session"
)

// newRedisClient configures a Redis client for one service instance.
func newRedisClient() *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:     net.JoinHostPort(requiredEnv("REDIS_HOST"), requiredEnv("REDIS_PORT")),
		Password: os.Getenv("REDIS_PASSWORD"),
	})
}

// ErrRedisValueChanged means a conditional write no longer matches the stored value.
var ErrRedisValueChanged = errors.New("Redis value changed")

// ReadRedisJSON returns the decoded record and the exact bytes read from Redis.
func ReadRedisJSON[T any](ctx context.Context, client *redis.Client, key string, missing error) (T, []byte, error) {
	var record T
	raw, err := client.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return record, nil, missing
	}
	if err != nil {
		return record, nil, err
	}
	if err := json.Unmarshal(raw, &record); err != nil {
		var zero T
		return zero, nil, err
	}
	return record, raw, nil
}

// WriteRedisJSON stores a JSON value, optionally requiring an exact previous value (its ... to be optional, you can't have multiple in there).
func WriteRedisJSON(ctx context.Context, client *redis.Client, key string, record any, ttl time.Duration, previous ...[]byte) error {
	if len(previous) > 1 {
		return errors.New("expected at most one previous Redis value")
	}
	raw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	if len(previous) == 0 {
		return client.Set(ctx, key, raw, ttl).Err()
	}

	err = client.SetIFEQ(ctx, key, raw, previous[0], ttl).Err()
	if errors.Is(err, redis.Nil) {
		return ErrRedisValueChanged
	}
	return err
}
