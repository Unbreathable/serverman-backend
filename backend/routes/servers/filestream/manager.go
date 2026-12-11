package filestream

import (
	"fmt"
	"path/filepath"
	"sync"

	"github.com/Unbreathable/serverman-backend/backend/internal/objects"
	"github.com/Unbreathable/serverman-backend/blockbucket"
)

type Data struct {
	VM      *blockbucket.VersionManager
	Storage objects.Storage
}

// ServerManager keeps one open VersionManager + Storage per server ID so WebSocket
// and HTTP routes share the same underlying Badger/bbolt handles without lock conflicts.
type ServerManager struct {
	dataDir string
	mu      sync.Mutex
	servers map[string]Data
}

func NewServerManager(dataDir string) *ServerManager {
	return &ServerManager{
		dataDir: dataDir,
		servers: make(map[string]Data),
	}
}

func (m *ServerManager) GetOrOpen(id string) (Data, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if d, ok := m.servers[id]; ok {
		return d, nil
	}

	serverDir := filepath.Join(m.dataDir, fmt.Sprintf("server-%s", id))
	vm, err := blockbucket.NewVersionManager(filepath.Join(serverDir, "versions.db"))
	if err != nil {
		return Data{}, fmt.Errorf("version manager: %w", err)
	}
	str, err := objects.NewBadgerStorage(filepath.Join(serverDir, "objects"))
	if err != nil {
		_ = vm.Close()
		return Data{}, fmt.Errorf("storage: %w", err)
	}

	d := Data{VM: vm, Storage: str}
	m.servers[id] = d
	return d, nil
}
