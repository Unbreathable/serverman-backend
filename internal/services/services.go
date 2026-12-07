package services

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/Liphium/lutil"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/redis/go-redis/v9"
)

var log = lutil.NewLogger("services")

// Services owns the clients for one application instance.
type Services struct {
	Redis *redis.Client
	S3    *s3.Client
}

// Connect creates and checks a fresh set of service clients.
func Connect() *Services {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	storage := newS3Client()
	client := newRedisClient()
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		panic(fmt.Errorf("connect to Redis: %w", err))
	}

	if _, err := storage.ListBuckets(ctx, &s3.ListBucketsInput{}); err != nil {
		_ = client.Close()
		panic(fmt.Errorf("connect to S3: %w", err))
	}

	return &Services{Redis: client, S3: storage}
}

// requiredEnv reads a required service setting and fails before making requests if absent.
func requiredEnv(name string) string {
	value := os.Getenv(name)
	if value == "" {
		panic(fmt.Sprintf("missing environment variable %s", name))
	}

	return value
}
