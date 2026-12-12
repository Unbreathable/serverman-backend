package servers

import (
	"fmt"
	"path/filepath"
	"sync"
	"time"

	"github.com/Liphium/lutil"
	"github.com/Liphium/neoroute/v2"
	"github.com/Unbreathable/serverman-backend/blockbucket"
)

var log = lutil.NewLogger("servers")

type Server struct {
	ID      string
	VM      *blockbucket.VersionManager
	Storage blockbucket.Storage

	reg       *neoroute.AdapterRegistry
	lockMu    sync.RWMutex
	lockToken string
	expiry    time.Time
}

func NewServer(id string, serverDir string) (*Server, error) {
	vm, err := blockbucket.NewVersionManager(filepath.Join(serverDir, "versions.db"))
	if err != nil {
		return nil, fmt.Errorf("version manager: %w", err)
	}
	str, err := blockbucket.NewBadgerStorage(filepath.Join(serverDir, "objects"))
	if err != nil {
		_ = vm.Close()
		return nil, fmt.Errorf("storage: %w", err)
	}

	return &Server{
		ID:      id,
		VM:      vm,
		Storage: str,
		reg:     neoroute.NewAdapterRegistry(),
	}, nil
}

// Lock locks the server to one user, returning a token they can use the sync objects.
func (s *Server) Lock(token string) (string, error) {
	return "", nil
}

func (s *Server) TriggerExpiry() {

}

func (s *Server) Unlock() {

}
