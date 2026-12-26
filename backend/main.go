//go:build release

package main

import (
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/starter"
)

func main() {
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/backend/starter")
	starter.Start()
}
