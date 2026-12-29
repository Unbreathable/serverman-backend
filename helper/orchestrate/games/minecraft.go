package games

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/helper/orchestrate"
	"github.com/Unbreathable/serverman-backend/helper/util"
	"resty.dev/v3"
)

var supportedMCVersions = []string{
	"26.3",
}

func Minecraft(version string) (orchestrate.Profile, error) {
	pgo.AllowLib("path/filepath")

	if !slices.Contains(supportedMCVersions, version) {
		return orchestrate.Profile{}, fmt.Errorf("unsupported minecraft version %q", version)
	}

	mcDir := "mc-" + version
	serverJarDest := filepath.Join(mcDir, "fabric-server-launch.jar")

	assets := append([]orchestrate.ProfileAsset{}, Java25Assets...)
	assets = append(assets,
		orchestrate.ProfileAsset{
			Name:       "fabric-server",
			ResolveURL: fabricServerResolver(version),
			Dest:       serverJarDest,
			Shared:     true,
		},
		orchestrate.ProfileAsset{
			Name:       "fabric-api",
			ResolveURL: fabricAPIResolver(version),
			Dest:       filepath.Join(mcDir, "mods", "fabric-api.jar"),
			Shared:     true,
			SymlinkTo:  filepath.Join("mods", "fabric-api.jar"),
		},
		orchestrate.ProfileAsset{
			Name:     "eula",
			Embedded: []byte("eula=true\n"),
			Dest:     "eula.txt",
		},
	)

	return orchestrate.Profile{
		ID:                "minecraft-" + version,
		Name:              "Minecraft " + version,
		Assets:            assets,
		EnableChunkSyncer: true,
		Watch: []orchestrate.WatchRule{
			{Path: "server.properties"},
			{Path: "*.json"},
			{Path: "world", Recursive: true},
		},
		Ignore: []string{
			"logs",
			"libraries",
			"mods",
			".fabric",
			"versions",
			"session.lock",
			"*.tmp",
			"region/*.mca",
			"region/*.mcc",
		},
		Launch: orchestrate.LaunchConfig{
			PreStart: func(ctx context.Context, lc orchestrate.LaunchContext) error {
				pgo.AllowLib("os", "path/filepath")

				updates := map[string]string{
					"server-port": fmt.Sprintf("%d", lc.Port),
					"white-list":  "false",
				}
				if util.DevMode {
					updates["online-mode"] = "false"
				}
				return editPropertiesFile(filepath.Join(lc.FilesDir, "server.properties"), updates)
			},
			ReadyLine:    "Done (",
			StopStrategy: orchestrate.StopStdin,
			StopCommand:  "stop\n",
			StopTimeout:  20 * time.Second,
			BuildCommand: func(lc orchestrate.LaunchContext) (string, []string, []string, error) {
				pgo.AllowLib("os", "path/filepath")

				javaBin, ok := findJavaBinary(filepath.Join(lc.RuntimesDir, "jre-25"))
				if !ok {
					return "", nil, nil, fmt.Errorf("java binary not found in %s", filepath.Join(lc.RuntimesDir, "jre-25"))
				}
				args := []string{"-Xms1G", "-Xmx4G", "-jar", filepath.Join(lc.RuntimesDir, serverJarDest), "nogui"}
				var env []string
				if lc.ChunkSock != "" {
					env = append(env, "SERVERMAN_CHUNK_SOCK="+lc.ChunkSock)
				}
				return javaBin, args, env, nil
			},
		},
	}, nil
}

func fabricServerResolver(mcVersion string) orchestrate.AssetURLResolver {
	return func(ctx context.Context, client *resty.Client) (string, error) {
		pgo.AllowLib("net/url", "resty.dev/v3", "github.com/Unbreathable/serverman-backend/helper/orchestrate")

		var loaders []struct {
			Loader struct{ Version string } `json:"loader"`
		}
		if err := orchestrate.FetchJSON(ctx, client, "https://meta.fabricmc.net/v2/versions/loader/"+url.PathEscape(mcVersion), &loaders); err != nil {
			return "", err
		}
		if len(loaders) == 0 {
			return "", fmt.Errorf("no fabric loader for MC %s", mcVersion)
		}

		var installers []struct{ Version string }
		if err := orchestrate.FetchJSON(ctx, client, "https://meta.fabricmc.net/v2/versions/installer", &installers); err != nil {
			return "", err
		}
		if len(installers) == 0 {
			return "", fmt.Errorf("no fabric installer found")
		}

		return fmt.Sprintf(
			"https://meta.fabricmc.net/v2/versions/loader/%s/%s/%s/server/jar",
			url.PathEscape(mcVersion), url.PathEscape(loaders[0].Loader.Version), url.PathEscape(installers[0].Version),
		), nil
	}
}

func fabricAPIResolver(mcVersion string) orchestrate.AssetURLResolver {
	return func(ctx context.Context, client *resty.Client) (string, error) {
		pgo.AllowLib("net/url", "resty.dev/v3", "github.com/Unbreathable/serverman-backend/helper/orchestrate")

		var versions []struct {
			Files []struct {
				URL     string `json:"url"`
				Primary bool   `json:"primary"`
			} `json:"files"`
		}

		apiURL := fmt.Sprintf(
			`https://api.modrinth.com/v2/project/fabric-api/version?loaders=%s&game_versions=%s`,
			url.QueryEscape(`["fabric"]`),
			url.QueryEscape(fmt.Sprintf(`[%q]`, mcVersion)),
		)
		if err := orchestrate.FetchJSON(ctx, client, apiURL, &versions); err != nil {
			return "", err
		}
		if len(versions) == 0 || len(versions[0].Files) == 0 {
			return "", fmt.Errorf("no fabric-api release for MC %s", mcVersion)
		}

		file := versions[0].Files[0]
		for _, f := range versions[0].Files {
			if f.Primary {
				file = f
				break
			}
		}
		return file.URL, nil
	}
}

func findJavaBinary(jreDir string) (string, bool) {
	pgo.AllowLib("os", "path/filepath")

	binName := "java"
	if runtime.GOOS == "windows" {
		binName = "java.exe"
	}
	entries, err := os.ReadDir(jreDir)
	if err != nil {
		return "", false
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		for _, sub := range [][]string{{"bin", binName}, {"Contents", "Home", "bin", binName}} {
			p := filepath.Join(append([]string{jreDir, e.Name()}, sub...)...)
			if info, err := os.Stat(p); err == nil && !info.IsDir() {
				return p, true
			}
		}
	}
	return "", false
}

func editPropertiesFile(path string, updates map[string]string) error {
	pgo.AllowLib("os", "path/filepath")

	if len(updates) == 0 {
		return nil
	}

	var lines []string
	data, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if len(data) > 0 {
		content := strings.TrimRight(string(data), "\r\n")
		lines = strings.Split(content, "\n")
	}

	seen := make(map[string]bool, len(updates))
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		key, _, ok := strings.Cut(trimmed, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		if val, exists := updates[key]; exists {
			lines[i] = key + "=" + val
			seen[key] = true
		}
	}

	var missing []string
	for k := range updates {
		if !seen[k] {
			missing = append(missing, k)
		}
	}
	slices.Sort(missing)
	for _, k := range missing {
		lines = append(lines, k+"="+updates[k])
	}

	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	out := strings.Join(lines, "\n") + "\n"
	return os.WriteFile(path, []byte(out), 0o644)
}
