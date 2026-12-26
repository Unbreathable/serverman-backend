package orchestrate

import (
	"archive/tar"
	"archive/zip"
	"compress/gzip"
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/Liphium/pgo"
	"resty.dev/v3"
)

const (
	defaultJavaMajor = 25
	defaultMCVersion = "26.3"
	chunkModJarName  = "serverman-chunks.jar"
)

//go:embed serverman-chunks.jar
var embeddedChunkModJar []byte

// SetupServer ensures Java, Fabric Server JAR, Fabric API mod, and the chunk mod are ready.
func (o *Orchestrate) SetupServer(ctx context.Context) error {
	pgo.AllowLib("archive/tar", "compress/gzip", "io", "log/slog", "net/url", "os", "path/filepath", "resty.dev/v3")
	pgo.Uses(PermServerSetup)

	client := resty.New()
	defer client.Close()

	javaBin, err := ensureJava(ctx, client, o.RuntimesDir(), defaultJavaMajor)
	if err != nil {
		return fmt.Errorf("setup java: %w", err)
	}

	filesDir := o.filesDir()
	serverJar := filepath.Join(filesDir, "fabric-server-launch.jar")
	if err := ensureFabricServer(ctx, client, serverJar, defaultMCVersion); err != nil {
		return fmt.Errorf("setup fabric server: %w", err)
	}

	if err := ensureFabricAPI(ctx, client, filepath.Join(filesDir, "mods"), defaultMCVersion); err != nil {
		return fmt.Errorf("setup fabric api: %w", err)
	}

	if err := ensureChunkMod(filepath.Join(filesDir, "mods")); err != nil {
		return fmt.Errorf("setup chunk mod: %w", err)
	}

	o.javaBin = javaBin
	o.serverJar = serverJar
	return nil
}

// IsEULAAccepted reports whether eula.txt in the server's files directory contains "eula=true".
func (o *Orchestrate) IsEULAAccepted() bool {
	pgo.AllowLib("os", "path/filepath")

	raw, err := os.ReadFile(filepath.Join(o.filesDir(), "eula.txt"))
	if err != nil {
		return false
	}
	for line := range strings.SplitSeq(string(raw), "\n") {
		if strings.EqualFold(strings.TrimSpace(line), "eula=true") {
			return true
		}
	}
	return false
}

// AcceptEULA writes "eula=true" to eula.txt in the server's files directory.
func (o *Orchestrate) AcceptEULA() error {
	pgo.AllowLib("os", "path/filepath")
	pgo.Uses(PermEULAAccept)

	filesDir := o.filesDir()
	if err := os.MkdirAll(filesDir, 0o755); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(filesDir, "eula.txt"), []byte("eula=true\n"), 0o644)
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

func ensureJava(ctx context.Context, client *resty.Client, runtimesDir string, javaMajor int) (string, error) {
	pgo.AllowLib("archive/tar", "compress/gzip", "io", "log/slog", "os", "path/filepath", "resty.dev/v3")

	jreDir := filepath.Join(runtimesDir, fmt.Sprintf("jre-%d", javaMajor))
	if bin, ok := findJavaBinary(jreDir); ok {
		return bin, nil
	}

	osName, archName, err := adoptiumPlatform()
	if err != nil {
		return "", err
	}

	downloadURL := fmt.Sprintf(
		"https://api.adoptium.net/v3/binary/latest/%d/ga/%s/%s/jre/hotspot/normal/eclipse",
		javaMajor, osName, archName,
	)

	tmpArchive := filepath.Join(runtimesDir, fmt.Sprintf("jre-%d.archive.tmp", javaMajor))
	defer os.Remove(tmpArchive)

	log.Info("downloading java runtime", "version", javaMajor, "os", osName, "arch", archName)
	if err := downloadFile(ctx, client, downloadURL, tmpArchive); err != nil {
		return "", err
	}

	tmpDir := jreDir + ".tmp"
	_ = os.RemoveAll(tmpDir)
	if runtime.GOOS == "windows" {
		err = extractZip(tmpArchive, tmpDir)
	} else {
		err = extractTarGz(tmpArchive, tmpDir)
	}
	if err != nil {
		_ = os.RemoveAll(tmpDir)
		return "", fmt.Errorf("extract jre: %w", err)
	}

	if _, ok := findJavaBinary(tmpDir); !ok {
		_ = os.RemoveAll(tmpDir)
		return "", fmt.Errorf("java binary not found in %s", tmpDir)
	}
	_ = os.RemoveAll(jreDir)
	if err := os.Rename(tmpDir, jreDir); err != nil {
		_ = os.RemoveAll(tmpDir)
		return "", fmt.Errorf("install jre: %w", err)
	}

	bin, ok := findJavaBinary(jreDir)
	if !ok {
		return "", fmt.Errorf("java binary not found in %s", jreDir)
	}
	return bin, nil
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

func ensureFabricServer(ctx context.Context, client *resty.Client, destPath, mcVersion string) error {
	pgo.AllowLib("io", "log/slog", "net/url", "os", "path/filepath", "resty.dev/v3")

	if _, err := os.Stat(destPath); err == nil {
		return nil
	}

	var loaders []struct {
		Loader struct{ Version string } `json:"loader"`
	}
	if err := fetchJSON(ctx, client, "https://meta.fabricmc.net/v2/versions/loader/"+url.PathEscape(mcVersion), &loaders); err != nil {
		return err
	}
	if len(loaders) == 0 {
		return fmt.Errorf("no fabric loader for MC %s", mcVersion)
	}

	var installers []struct{ Version string }
	if err := fetchJSON(ctx, client, "https://meta.fabricmc.net/v2/versions/installer", &installers); err != nil {
		return err
	}
	if len(installers) == 0 {
		return fmt.Errorf("no fabric installer found")
	}

	jarURL := fmt.Sprintf(
		"https://meta.fabricmc.net/v2/versions/loader/%s/%s/%s/server/jar",
		url.PathEscape(mcVersion), url.PathEscape(loaders[0].Loader.Version), url.PathEscape(installers[0].Version),
	)
	log.Info("downloading fabric server", "mc", mcVersion, "loader", loaders[0].Loader.Version)
	return downloadFile(ctx, client, jarURL, destPath)
}

func ensureFabricAPI(ctx context.Context, client *resty.Client, modsDir, mcVersion string) error {
	pgo.AllowLib("io", "log/slog", "net/url", "os", "path/filepath", "resty.dev/v3")

	var versions []struct {
		Files []struct {
			URL      string `json:"url"`
			Filename string `json:"filename"`
			Primary  bool   `json:"primary"`
		} `json:"files"`
	}

	apiURL := fmt.Sprintf(
		`https://api.modrinth.com/v2/project/fabric-api/version?loaders=%s&game_versions=%s`,
		url.QueryEscape(`["fabric"]`),
		url.QueryEscape(fmt.Sprintf(`[%q]`, mcVersion)),
	)
	if err := fetchJSON(ctx, client, apiURL, &versions); err != nil {
		return err
	}
	if len(versions) == 0 || len(versions[0].Files) == 0 {
		return fmt.Errorf("no fabric-api release for MC %s", mcVersion)
	}

	file := versions[0].Files[0]
	for _, f := range versions[0].Files {
		if f.Primary {
			file = f
			break
		}
	}

	filename := filepath.Base(file.Filename)
	destPath := filepath.Join(modsDir, filename)
	if _, err := os.Stat(destPath); err == nil {
		return nil
	}
	log.Info("downloading fabric-api", "mc", mcVersion, "file", filename)
	return downloadFile(ctx, client, file.URL, destPath)
}

func ensureChunkMod(modsDir string) error {
	pgo.AllowLib("path/filepath", "os")

	destPath := filepath.Join(modsDir, chunkModJarName)
	return os.WriteFile(destPath, embeddedChunkModJar, 0o644)
}

func fetchJSON(ctx context.Context, client *resty.Client, targetURL string, out any) error {
	pgo.AllowLib("resty.dev/v3")

	resp, err := client.R().SetContext(ctx).SetHeader("User-Agent", "serverman-helper/1.0").Get(targetURL)
	if err != nil {
		return err
	}
	if resp.StatusCode() < http.StatusOK || resp.StatusCode() >= http.StatusMultipleChoices {
		return fmt.Errorf("GET %s: status %s", targetURL, resp.Status())
	}
	return json.Unmarshal(resp.Bytes(), out)
}

func downloadFile(ctx context.Context, client *resty.Client, targetURL, destPath string) error {
	pgo.AllowLib("io", "os", "path/filepath", "resty.dev/v3")

	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return err
	}
	resp, err := client.R().SetContext(ctx).SetHeader("User-Agent", "serverman-helper/1.0").SetResponseDoNotParse(true).Get(targetURL)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode() < http.StatusOK || resp.StatusCode() >= http.StatusMultipleChoices {
		return fmt.Errorf("GET %s: status %s", targetURL, resp.Status())
	}

	tmpPath := destPath + ".tmp"
	if err := writeStream(tmpPath, 0o644, resp.Body); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return os.Rename(tmpPath, destPath)
}

func extractTarGz(archivePath, destDir string) error {
	pgo.AllowLib("archive/tar", "compress/gzip", "io", "os", "path/filepath")

	f, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer f.Close()

	gz, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer gz.Close()

	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		target, err := safeExtractPath(destDir, hdr.Name)
		if err != nil {
			return err
		}

		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, os.FileMode(hdr.Mode)); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := writeStream(target, os.FileMode(hdr.Mode), tr); err != nil {
				return err
			}
		case tar.TypeSymlink:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			if err := os.Symlink(hdr.Linkname, target); err != nil {
				return err
			}
		}
	}
}

func extractZip(archivePath, destDir string) error {
	pgo.AllowLib("archive/zip", "io", "os", "path/filepath", "github.com/Unbreathable/serverman-backend/blockbucket")

	zr, err := zip.OpenReader(archivePath)
	if err != nil {
		return err
	}
	defer zr.Close()

	for _, f := range zr.File {
		target, err := safeExtractPath(destDir, f.Name)
		if err != nil {
			return err
		}
		if f.FileInfo().IsDir() {
			if err := os.MkdirAll(target, f.Mode()); err != nil {
				return err
			}
			continue
		}
		rc, err := f.Open()
		if err != nil {
			return err
		}
		err = writeStream(target, f.Mode(), rc)
		_ = rc.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func safeExtractPath(destDir, name string) (string, error) {
	pgo.AllowLib("path/filepath")

	cleanDest := filepath.Clean(destDir)
	target := filepath.Clean(filepath.Join(cleanDest, name))
	if target != cleanDest && !strings.HasPrefix(target, cleanDest+string(filepath.Separator)) {
		return "", fmt.Errorf("invalid archive path %q", name)
	}
	return target, nil
}

func writeStream(destPath string, mode os.FileMode, r io.Reader) error {
	pgo.AllowLib("os", "path/filepath", "io")

	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return err
	}
	out, err := os.OpenFile(destPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, r); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}
