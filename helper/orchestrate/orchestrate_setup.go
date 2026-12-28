package orchestrate

import (
	"archive/tar"
	"archive/zip"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"resty.dev/v3"
)

const (
	versionFileVersion = 1
)

type versionFile struct {
	Version int `json:"version"`

	// Dest path (in runtimes) -> Last used URL
	VersionMap map[string]string `json:"map"`
}

// SetupServer ensures Java, Fabric Server JAR, Fabric API mod, and the chunk mod are ready.
func (o *Orchestrate) SetupServer(ctx context.Context) error {
	pgo.Allow(PermUploadDelete) // For deleting any files that are now assets
	pgo.Allow(blockbucket.PermStorageRead, blockbucket.PermVersionsRead)
	pgo.AllowLib("archive/tar", "archive/zip", "compress/gzip", "context", "io", "log/slog", "net", "os", "path/filepath", "sync", "github.com/Unbreathable/serverman-backend/blockbucket", "github.com/fsnotify/fsnotify", "resty.dev/v3", "github.com/Unbreathable/serverman-backend/helper/util", "golang.org/x/sync/semaphore")
	pgo.Uses(PermServerSetup)

	client := resty.New()
	defer client.Close()

	// Read versions file
	versionsPath := filepath.Join(o.RuntimesDir(), "versions.json")
	bytes, err := os.ReadFile(versionsPath)
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("read versions: %w", err)
	}
	var versions versionFile
	if err == nil {
		if err := json.Unmarshal(bytes, &versions); err != nil {
			return fmt.Errorf("parse versions: %w", err)
		}
		if versions.VersionMap == nil {
			versions.VersionMap = make(map[string]string)
		}
	} else {
		versions = versionFile{
			Version:    versionFileVersion,
			VersionMap: make(map[string]string),
		}
	}
	if versions.Version != versionFileVersion {
		return fmt.Errorf("unsupported versions file version %d", versions.Version)
	}

	// Materialize files/ directory before placing profile assets so assets/symlinks aren't wiped.
	filesFolder := o.filesDir()
	if err := os.RemoveAll(filesFolder); err != nil {
		return fmt.Errorf("remove files folder: %w", err)
	}

	// Download all of the assets
	for _, asset := range o.profile.Assets {
		// OS + architecture filters
		if asset.OS != nil && !slices.Contains(asset.OS, runtime.GOOS) {
			continue
		}
		if asset.Arch != nil && !slices.Contains(asset.Arch, runtime.GOARCH) {
			continue
		}

		if !asset.Shared {
			o.isAssetPath[filepath.ToSlash(filepath.Clean(asset.Dest))] = true
		} else if asset.SymlinkTo != "" {
			o.isAssetPath[filepath.ToSlash(filepath.Clean(asset.SymlinkTo))] = true
		}

		if asset.Shared {
			if err := o.handleSharedAsset(ctx, client, &versions, asset); err != nil {
				return fmt.Errorf("shared asset %q: %w", asset.Name, err)
			}
		} else {
			if err := o.handleRegularAsset(ctx, client, asset); err != nil {
				return fmt.Errorf("asset %q: %w", asset.Name, err)
			}
		}
	}

	if err := os.MkdirAll(o.RuntimesDir(), 0o755); err != nil {
		return fmt.Errorf("mkdir runtimes: %w", err)
	}
	encodedVersions, err := json.MarshalIndent(versions, "", "  ")
	if err != nil {
		return fmt.Errorf("encode versions: %w", err)
	}
	if err := os.WriteFile(versionsPath, encodedVersions, 0o644); err != nil {
		return fmt.Errorf("write versions: %w", err)
	}

	// Actually put all of the objects on disk
	objects, err := o.vm.GetObjects()
	if err != nil {
		return fmt.Errorf("get objects: %w", err)
	}
	for _, obj := range objects {
		if !obj.IsRealFile() {
			continue
		}
		path, err := obj.FilePath(filesFolder)
		if err != nil {
			return fmt.Errorf("get file path for object %s: %w", obj.ObjectId, err)
		}

		// Delete if it is now an asset
		if o.IsAssetPath(path) {
			if err := o.uploader.Delete(obj.ObjectId); err != nil {
				return fmt.Errorf("delete object %s: %w", obj.ObjectId, err)
			}
			continue
		}

		if err := writeObjectToDisk(o.storage, obj.BlobKey(), path); err != nil {
			return fmt.Errorf("write blob %s: %w", obj.BlobKey(), err)
		}
	}

	// Start background syncers
	return o.initSyncers()
}

func (o *Orchestrate) handleSharedAsset(ctx context.Context, client *resty.Client, versions *versionFile, asset ProfileAsset) error {
	pgo.AllowLib("archive/tar", "archive/zip", "compress/gzip", "io", "log/slog", "os", "path/filepath", "github.com/Unbreathable/serverman-backend/blockbucket", "resty.dev/v3")

	destPath := filepath.Join(o.RuntimesDir(), asset.Dest)
	destKey := filepath.ToSlash(filepath.Clean(asset.Dest))

	if len(asset.Embedded) > 0 {
		if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(destPath, asset.Embedded, 0o644); err != nil {
			return err
		}
	} else {
		downloadURL := asset.URL
		if asset.ResolveURL != nil {
			resolved, err := asset.ResolveURL(ctx, client)
			if err != nil {
				// Fall back to cached copy if offline / API error and asset already exists.
				if _, statErr := os.Stat(destPath); statErr == nil {
					log.Warn("resolve asset url failed, using cached copy", "asset", asset.Name, "err", err)
					downloadURL = ""
				} else {
					return fmt.Errorf("resolve url: %w", err)
				}
			} else {
				downloadURL = resolved
			}
		}

		if downloadURL != "" {
			_, statErr := os.Stat(destPath)
			if statErr != nil || versions.VersionMap[destKey] != downloadURL {
				log.Info("downloading shared asset", "asset", asset.Name, "dest", destKey)
				if err := downloadAndExtractAsset(ctx, client, downloadURL, destPath, asset.Archive); err != nil {
					return err
				}
				versions.VersionMap[destKey] = downloadURL
			}
		}
	}

	if asset.SymlinkTo != "" {
		linkPath := filepath.Join(o.filesDir(), asset.SymlinkTo)
		if err := os.MkdirAll(filepath.Dir(linkPath), 0o755); err != nil {
			return err
		}
		_ = os.RemoveAll(linkPath)
		if err := os.Symlink(destPath, linkPath); err != nil {
			return fmt.Errorf("symlink %q -> %q: %w", linkPath, destPath, err)
		}
	}

	return nil
}

func (o *Orchestrate) handleRegularAsset(ctx context.Context, client *resty.Client, asset ProfileAsset) error {
	pgo.AllowLib("archive/tar", "archive/zip", "compress/gzip", "io", "os", "path/filepath", "github.com/Unbreathable/serverman-backend/blockbucket", "resty.dev/v3")

	destPath := filepath.Join(o.filesDir(), asset.Dest)

	if len(asset.Embedded) > 0 {
		if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
			return err
		}
		return os.WriteFile(destPath, asset.Embedded, 0o644)
	}

	downloadURL := asset.URL
	if asset.ResolveURL != nil {
		resolved, err := asset.ResolveURL(ctx, client)
		if err != nil {
			return fmt.Errorf("resolve url: %w", err)
		}
		downloadURL = resolved
	}
	if downloadURL == "" {
		return fmt.Errorf("no source configured for asset %q", asset.Name)
	}

	return downloadAndExtractAsset(ctx, client, downloadURL, destPath, asset.Archive)
}

func downloadAndExtractAsset(ctx context.Context, client *resty.Client, downloadURL, destPath string, archive AssetArchive) error {
	pgo.AllowLib("archive/tar", "archive/zip", "compress/gzip", "io", "os", "path/filepath", "github.com/Unbreathable/serverman-backend/blockbucket", "resty.dev/v3")

	if archive == ArchiveNone {
		return downloadFile(ctx, client, downloadURL, destPath)
	}

	tmpArchive := destPath + ".archive.tmp"
	defer os.Remove(tmpArchive)
	if err := downloadFile(ctx, client, downloadURL, tmpArchive); err != nil {
		return err
	}

	tmpDir := destPath + ".tmp"
	_ = os.RemoveAll(tmpDir)

	var err error
	switch archive {
	case ArchiveZip:
		err = extractZip(tmpArchive, tmpDir)
	case ArchiveTarGz:
		err = extractTarGz(tmpArchive, tmpDir)
	default:
		return fmt.Errorf("unsupported archive format %q", archive)
	}
	if err != nil {
		_ = os.RemoveAll(tmpDir)
		return fmt.Errorf("extract %s: %w", archive, err)
	}

	_ = os.RemoveAll(destPath)
	if err := os.Rename(tmpDir, destPath); err != nil {
		_ = os.RemoveAll(tmpDir)
		return fmt.Errorf("install extracted asset: %w", err)
	}
	return nil
}

func FetchJSON(ctx context.Context, client *resty.Client, targetURL string, out any) error {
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
