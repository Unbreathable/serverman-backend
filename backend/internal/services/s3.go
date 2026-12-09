package services

import (
	"net"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// newS3Client configures path-style access to the S3-compatible service.
func newS3Client() *s3.Client {
	host := requiredEnv("S3_HOST")
	scheme := "http"
	if strings.HasPrefix(host, "https://") {
		scheme = "https"
	}

	host = strings.TrimPrefix(strings.TrimPrefix(host, "https://"), "http://")
	endpoint := url.URL{Scheme: scheme, Host: net.JoinHostPort(host, requiredEnv("S3_PORT"))}

	return s3.New(s3.Options{
		BaseEndpoint: aws.String(endpoint.String()),
		Region:       "us-east-1",
		UsePathStyle: true,
		Credentials: aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider(
			requiredEnv("S3_ACCESS_KEY"), requiredEnv("S3_SECRET_KEY"), "",
		)),
	})
}
