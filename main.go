package main

import (
	"fmt"
	"os"

	"github.com/Liphium/magic/pkg/databases/redis"
	"github.com/Liphium/magic/v4"
	"github.com/Liphium/magic/v4/mconfig"
)

func main() {
	magic.Start(magic.Config{
		AppName: "serverman-backend",
		PlanDeployment: func(ctx *mconfig.Context) {
			r := redis.NewDriver("redis:8")
			ctx.Register(r)
			ctx.WithEnvironment(mconfig.Environment{
				"REDIS_HOST":     r.Host(ctx),
				"REDIS_PORT":     r.Port(ctx),
				"REDIS_PASSWORD": r.Password(),
			})
		},
		StartFunction: func() {
			fmt.Println("Redis:", os.Getenv("REDIS_HOST"), os.Getenv("REDIS_PORT"), os.Getenv("REDIS_PASSWORD"))

			select {}
		},
	})
}
