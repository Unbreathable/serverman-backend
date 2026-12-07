package starter

import (
	"fmt"

	"github.com/Liphium/magic/pkg/databases/redis"
	"github.com/Liphium/magic/pkg/services/seaweedfs"
	"github.com/Liphium/magic/v4"
	"github.com/Liphium/magic/v4/mconfig"
)

// BuildMagicConfig defines the development services and environment for Magic.
func BuildMagicConfig() magic.Config {
	return magic.Config{
		AppName: "serverman-backend",
		PlanDeployment: func(ctx *mconfig.Context) {
			cache := redis.NewDriver("redis:8.8.0")
			storage := seaweedfs.NewDriver("chrislusf/seaweedfs:4.41")
			ctx.Register(cache)
			ctx.Register(storage)

			port := ctx.ValuePort(8080)
			ctx.WithEnvironment(mconfig.Environment{
				"MINIMUM_LOG_LEVEL": mconfig.ValueStatic("debug"),
				"BACKEND_URL": mconfig.ValueWithBase([]mconfig.EnvironmentValue{port}, func(s []string) string {
					return fmt.Sprintf("http://localhost:%s", s[0])
				}),
				"PORT": port,

				"REDIS_HOST":     cache.Host(ctx),
				"REDIS_PORT":     cache.Port(ctx),
				"REDIS_PASSWORD": cache.Password(),

				"S3_HOST":       storage.Host(ctx),
				"S3_PORT":       storage.Port(ctx),
				"S3_ACCESS_KEY": storage.AccessKey(),
				"S3_SECRET_KEY": storage.SecretKey(),
			})

			_ = ctx.LoadSecretsToEnvironment(".env")
		},
		StartFunction: Start,
	}
}
