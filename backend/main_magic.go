//go:build !release

package main

import (
	"github.com/Liphium/magic/v4"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/starter"
)

func main() {
	pgo.AllowLib("github.com/Liphium/magic/v4", "github.com/Liphium/magic/v4/scripting", "github.com/Unbreathable/serverman-backend/backend/starter")
	magic.Start(starter.BuildMagicConfig())
}
