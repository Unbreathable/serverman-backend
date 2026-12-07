package services

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/Liphium/lutil"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"gorm.io/gorm"
)

var log = lutil.NewLogger("services")

// Services owns the clients for one application instance.
type Services struct {
	DB *gorm.DB
	S3 *s3.Client
}

// Connect creates and checks a fresh set of service clients.
func Connect() *Services {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db := newPostgresDB()
	storage := newS3Client()
	if _, err := storage.ListBuckets(ctx, &s3.ListBucketsInput{}); err != nil {
		panic(fmt.Errorf("connect to S3: %w", err))
	}

	return &Services{DB: db, S3: storage}
}

// requiredEnv reads a required service setting and fails before making requests if absent.
func requiredEnv(name string) string {
	value := os.Getenv(name)
	if value == "" {
		panic(fmt.Sprintf("missing environment variable %s", name))
	}

	return value
}
