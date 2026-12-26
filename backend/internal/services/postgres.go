package services

import (
	"fmt"
	"os"

	"github.com/Liphium/pgo"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// newPostgresDB opens a GORM PostgreSQL connection and ensures the uuid-ossp extension exists.
func newPostgresDB() *gorm.DB {
	pgo.AllowLib("log/slog", "os", "gorm.io/driver/postgres", "gorm.io/gorm")
	sslmode := os.Getenv("POSTGRES_SSLMODE")
	if sslmode == "" {
		sslmode = "disable"
	}

	dsn := fmt.Sprintf(
		"host=%s port=%s user=%s password=%s dbname=%s sslmode=%s",
		requiredEnv("POSTGRES_HOST"),
		requiredEnv("POSTGRES_PORT"),
		requiredEnv("POSTGRES_USER"),
		os.Getenv("POSTGRES_PASSWORD"),
		requiredEnv("POSTGRES_DB"),
		sslmode,
	)

	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Warn),
	})
	if err != nil {
		panic(fmt.Errorf("connect to PostgreSQL: %w", err))
	}

	if err := db.Exec(`CREATE EXTENSION IF NOT EXISTS "uuid-ossp";`).Error; err != nil {
		panic(fmt.Errorf("enable uuid-ossp extension: %w", err))
	}

	log.Info("Connected to PostgreSQL", "host", os.Getenv("POSTGRES_HOST"), "db", os.Getenv("POSTGRES_DB"))
	return db
}
