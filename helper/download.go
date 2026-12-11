package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/zeebo/xxh3"
	"resty.dev/v3"
)

// downloadFile streams downloadURL into destPath and verifies its xxh3-128 hash if expectedHash is non-empty.
// On any error or hash mismatch, the partial file at destPath is removed.
func downloadFile(ctx context.Context, httpClient *resty.Client, downloadURL, destPath, expectedHash string) error {
	resp, err := httpClient.R().
		SetContext(ctx).
		SetResponseDoNotParse(true).
		Get(downloadURL)
	if err != nil {
		return fmt.Errorf("download %s: %w", downloadURL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode() < 200 || resp.StatusCode() >= 300 {
		return fmt.Errorf("download %s: unexpected status %s", downloadURL, resp.Status())
	}

	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return fmt.Errorf("create dest dir: %w", err)
	}

	f, err := os.Create(destPath)
	if err != nil {
		return fmt.Errorf("create file %s: %w", destPath, err)
	}
	cleanup := true
	defer func() {
		_ = f.Close()
		if cleanup {
			_ = os.Remove(destPath)
		}
	}()

	hasher := xxh3.New()
	if _, err := io.Copy(f, io.TeeReader(resp.Body, hasher)); err != nil {
		return fmt.Errorf("stream to %s: %w", destPath, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close %s: %w", destPath, err)
	}

	if expectedHash != "" {
		sum := hasher.Sum128().Bytes()
		gotHash := hex.EncodeToString(sum[:])
		if gotHash != expectedHash {
			return fmt.Errorf("hash mismatch for %s: got %s, want %s", destPath, gotHash, expectedHash)
		}
	}

	cleanup = false
	return nil
}

// hashFile computes the xxh3-128 hex hash of a file on disk.
func hashFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	h := xxh3.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}

	sum := h.Sum128().Bytes()
	return hex.EncodeToString(sum[:]), nil
}
