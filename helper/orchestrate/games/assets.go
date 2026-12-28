package games

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"runtime"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/helper/orchestrate"
	"resty.dev/v3"
)

// Shared runtime asset definitions live here so multiple game profiles reuse the exact
// same Dest paths under runtimesDir and never collide or duplicate downloads.

var (
	// Java25Assets provides the Adoptium Temurin JRE 25 runtime for the current OS/arch.
	Java25Assets = JavaAssets(25)

	// Java21Assets provides the Adoptium Temurin JRE 21 runtime for the current OS/arch.
	Java21Assets = JavaAssets(21)
)

// JavaAssets returns OS-filtered ProfileAssets for an Adoptium Temurin JRE of the given major version.
func JavaAssets(major int) []orchestrate.ProfileAsset {
	dest := fmt.Sprintf("jre-%d", major)
	name := fmt.Sprintf("jre-%d", major)
	resolver := adoptiumJREResolver(major)

	return []orchestrate.ProfileAsset{
		{
			Name:       name,
			ResolveURL: resolver,
			Dest:       dest,
			Shared:     true,
			Archive:    orchestrate.ArchiveZip,
			OS:         []string{"windows"},
		},
		{
			Name:       name,
			ResolveURL: resolver,
			Dest:       dest,
			Shared:     true,
			Archive:    orchestrate.ArchiveTarGz,
			OS:         []string{"linux", "darwin"},
		},
	}
}

func adoptiumJREResolver(major int) orchestrate.AssetURLResolver {
	return func(ctx context.Context, client *resty.Client) (string, error) {
		pgo.AllowLib("resty.dev/v3")

		osName, archName, err := adoptiumPlatform()
		if err != nil {
			return "", err
		}

		// Use the metadata endpoint so the resolved download URL includes the exact JRE release version.
		apiURL := fmt.Sprintf(
			"https://api.adoptium.net/v3/assets/latest/%d/hotspot?architecture=%s&image_type=jre&os=%s&vendor=eclipse",
			major, archName, osName,
		)
		resp, err := client.R().SetContext(ctx).SetHeader("User-Agent", "serverman-helper/1.0").Get(apiURL)
		if err != nil {
			return "", fmt.Errorf("query adoptium jre-%d: %w", major, err)
		}
		if resp.StatusCode() < http.StatusOK || resp.StatusCode() >= http.StatusMultipleChoices {
			return "", fmt.Errorf("query adoptium jre-%d: status %s", major, resp.Status())
		}

		var releases []struct {
			Binary struct {
				Package struct {
					Link string `json:"link"`
				} `json:"package"`
			} `json:"binary"`
		}
		if err := json.Unmarshal(resp.Bytes(), &releases); err != nil {
			return "", fmt.Errorf("decode adoptium jre-%d: %w", major, err)
		}
		if len(releases) == 0 || releases[0].Binary.Package.Link == "" {
			return "", fmt.Errorf("no adoptium jre-%d binary found for %s/%s", major, osName, archName)
		}
		return releases[0].Binary.Package.Link, nil
	}
}

func adoptiumPlatform() (string, string, error) {
	osMap := map[string]string{"linux": "linux", "darwin": "mac", "windows": "windows"}
	archMap := map[string]string{"amd64": "x64", "arm64": "aarch64"}

	osName, ok := osMap[runtime.GOOS]
	if !ok {
		return "", "", fmt.Errorf("unsupported OS %q", runtime.GOOS)
	}
	archName, ok := archMap[runtime.GOARCH]
	if !ok {
		return "", "", fmt.Errorf("unsupported arch %q", runtime.GOARCH)
	}
	return osName, archName, nil
}
