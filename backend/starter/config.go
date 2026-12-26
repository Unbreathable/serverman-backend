package starter

import (
	"github.com/Liphium/magic/pkg/databases/postgres"
	"github.com/Liphium/magic/v4"
	"github.com/Liphium/magic/v4/mconfig"
	"github.com/Liphium/magic/v4/scripting"
	"github.com/Liphium/pgo"
	"github.com/spf13/pflag"
)

var uuidsFlag = pflag.String("uuids", "", "comma-separated list of allowed Minecraft UUIDs")

// BuildMagicConfig defines the development services and environment for Magic.
func BuildMagicConfig() magic.Config {
	pgo.AllowLib("github.com/Liphium/magic/v4/scripting")
	return magic.Config{
		AppName: "serverman-backend",
		PlanDeployment: func(ctx *mconfig.Context) {
			pgo.AllowLib(
				"github.com/Liphium/magic/pkg/databases/postgres",
				"github.com/Liphium/magic/v4/mconfig",
			)
			pg := postgres.NewDriver("postgres:18").NewDatabase("serverman")
			ctx.Register(pg)

			env := "dev"
			if ctx.Profile() == "prod" {
				env = "prod"
			}

			port := ctx.ValuePort(8080)
			envVars := mconfig.Environment{
				"ENVIRONMENT":       mconfig.ValueStatic(env),
				"MINIMUM_LOG_LEVEL": mconfig.ValueStatic("debug"),
				"LISTEN":            mconfig.ValueStatic("localhost"),
				"PORT":              port,

				"DATA_DIRECTORY": mconfig.ValueStatic("./data"),

				"POSTGRES_HOST":     pg.Host(ctx),
				"POSTGRES_PORT":     pg.Port(ctx),
				"POSTGRES_USER":     pg.Username(),
				"POSTGRES_PASSWORD": pg.Password(),
				"POSTGRES_DB":       mconfig.ValueStatic("serverman"),
				"POSTGRES_SSLMODE":  mconfig.ValueStatic("disable"),
			}
			if *uuidsFlag != "" {
				envVars["ALLOWED_UUIDS"] = mconfig.ValueStatic(*uuidsFlag)
			}
			ctx.WithEnvironment(envVars)

			_ = ctx.LoadSecretsToEnvironment(".env")
		},
		StartFunction: Start,
		Scripts: []scripting.Script{
			scripting.CreateScript("create-account", "Create an account in the database.", CreateAccount),
			scripting.CreateScript("create-session", "Create a dev session token for an existing account.", CreateSession),
			scripting.CreateScript("create-server", "Create a server for an existing account.", CreateServer),
			scripting.CreateScript("add-member", "Add an account as a member of a server.", AddMember),
			scripting.CreateScript("wipe", "Reset the database and remove local server data directories.", Wipe),
		},
	}
}
