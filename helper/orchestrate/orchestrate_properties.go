package orchestrate

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/Liphium/pgo"
)

// EditServerProperties updates or appends key=value entries in server.properties,
// preserving existing comments, blank lines, and ordering of untouched keys.
func (o *Orchestrate) EditServerProperties(updates map[string]string) error {
	pgo.AllowLib("os", "path/filepath")
	pgo.Uses(PermServerPropertiesWrite)

	return editPropertiesFile(filepath.Join(o.filesDir(), "server.properties"), updates)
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
