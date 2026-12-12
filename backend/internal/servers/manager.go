package servers

import (
	"fmt"
	"path/filepath"
	"sync"
)

// ServerManager keeps one open VersionManager + Storage per server ID so WebSocket
// and HTTP routes share the same underlying Badger/bbolt handles without lock conflicts.
type ServerManager struct {
	dataDir string
	mu      sync.RWMutex
	servers map[string]*Server
}

func NewServerManager(dataDir string) *ServerManager {
	return &ServerManager{
		dataDir: dataDir,
		servers: make(map[string]*Server),
	}
}

// Get returns an already-open server without creating or opening one from disk.
func (m *ServerManager) Get(id string) (*Server, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s, ok := m.servers[id]
	return s, ok
}

func (m *ServerManager) GetOrOpen(id string) (*Server, error) {
	m.mu.RLock()
	if s, ok := m.servers[id]; ok {
		m.mu.RUnlock()
		return s, nil
	}
	m.mu.RUnlock()

	m.mu.Lock()
	defer m.mu.Unlock()

	if s, ok := m.servers[id]; ok {
		return s, nil
	}

	serverDir := filepath.Join(m.dataDir, fmt.Sprintf("server-%s", id))
	srv, err := NewServer(id, serverDir)
	if err != nil {
		return nil, fmt.Errorf("open server %s: %w", id, err)
	}

	m.servers[id] = srv
	return srv, nil
}
