package games

import "github.com/Unbreathable/serverman-backend/helper/orchestrate"

var supportedMCVersions = []string{
	"26.3",
}

func Minecraft(version string) orchestrate.Profile {
	return orchestrate.Profile{
		ID:   "minecraft",
		Name: "minecraft",
	}
}
