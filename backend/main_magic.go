//go:build !release

package main

import (
	"github.com/Liphium/magic/v4"
	"github.com/Unbreathable/serverman-backend/backend/starter"
)

func main() {
	magic.Start(starter.BuildMagicConfig())
}
