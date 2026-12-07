package services

import (
	"net"
	"os"

	"github.com/redis/go-redis/v9"
)

// newRedisClient configures a Redis client for one service instance.
func newRedisClient() *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:     net.JoinHostPort(requiredEnv("REDIS_HOST"), requiredEnv("REDIS_PORT")),
		Password: os.Getenv("REDIS_PASSWORD"),
	})
}
