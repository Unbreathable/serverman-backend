package orchestrate

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEditPropertiesFile_CreatesNew(t *testing.T) {
	path := filepath.Join(t.TempDir(), "server.properties")

	err := editPropertiesFile(path, map[string]string{
		"server-port": "25566",
		"white-list":  "false",
	})
	require.NoError(t, err)

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, "server-port=25566\nwhite-list=false\n", string(got))
}

func TestEditPropertiesFile_UpdatesAndPreservesComments(t *testing.T) {
	path := filepath.Join(t.TempDir(), "server.properties")
	initial := "#Minecraft server properties\n#Sat Dec 19\n\nserver-port=25565\nmotd=Hello\nwhite-list=true\n"
	require.NoError(t, os.WriteFile(path, []byte(initial), 0o644))

	err := editPropertiesFile(path, map[string]string{
		"server-port": "30000",
		"online-mode": "true",
	})
	require.NoError(t, err)

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	expected := "#Minecraft server properties\n#Sat Dec 19\n\nserver-port=30000\nmotd=Hello\nwhite-list=true\nonline-mode=true\n"
	assert.Equal(t, expected, string(got))
}
