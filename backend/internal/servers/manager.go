package servers

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/Liphium/lutil"
	"github.com/Unbreathable/serverman-backend/backend/internal/services"
)

// ServerManager keeps one open VersionManager + Storage per server ID so WebSocket and HTTP routes share the same underlying Badger/bbolt handles without lock conflicts.
type ServerManager struct {
	Services *services.Services
	dataDir  string
	mu       sync.RWMutex
	servers  map[string]*Server
}

func NewServerManager(srv *services.Services, dataDir string) *ServerManager {
	if srv != nil && srv.DB != nil {
		if err := srv.DB.AutoMigrate(&ServerRecord{}, &ServerMember{}); err != nil {
			lutil.Fatal(log, "couldn't migrate server tables", "err", err)
		}
	}

	return &ServerManager{
		Services: srv,
		dataDir:  dataDir,
		servers:  make(map[string]*Server),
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

// Delete closes an open server (if any), removes it from the manager, and deletes its data directory.
func (m *ServerManager) Delete(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if s, ok := m.servers[id]; ok {
		s.Close()
		delete(m.servers, id)
	}

	serverDir := filepath.Join(m.dataDir, fmt.Sprintf("server-%s", id))
	if err := os.RemoveAll(serverDir); err != nil {
		return fmt.Errorf("remove server %s dir: %w", id, err)
	}
	return nil
}
