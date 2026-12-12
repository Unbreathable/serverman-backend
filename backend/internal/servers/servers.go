package servers

import (
	"crypto/subtle"
	"fmt"
	"hash/fnv"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/Liphium/lutil"
	"github.com/Liphium/neoroute/v2"
	"github.com/Unbreathable/serverman-backend/backend/util"
	"github.com/Unbreathable/serverman-backend/blockbucket"
)

var log = lutil.NewLogger("servers")

const tokenLength = 32
const reconnectDuration = 30 * time.Second

type Server struct {
	ID      string
	VM      *blockbucket.VersionManager
	Storage blockbucket.Storage
	Events  *neoroute.AdapterRegistry

	lockMu      sync.RWMutex
	lockToken   string
	expiryTimer *time.Timer
	objectLocks [256]sync.Mutex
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
		Events:  neoroute.NewAdapterRegistry(),
	}, nil
}

// Lock locks the server to one user, returning whether we used the token to lock.
func (s *Server) Lock(token string) bool {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()

	if s.lockToken != "" && s.lockToken != token {
		return false
	}

	s.lockToken = token
	if s.expiryTimer != nil {
		_ = s.Events.Broadcast(CreateReconnectedEvent(blockbucket.ReconnectedEvent{}))
		s.expiryTimer.Stop()
		s.expiryTimer = nil
	}
	return true
}

// OnConnect registers the provided token and adapter, if it is already taken, we generate a new token for the user.
func (s *Server) OnConnect(token string, adapter neoroute.Adapter) (string, bool) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()

	// Generate a new token for the user if there isn't one
	if token == "" || slices.Contains(s.Events.GetAdapters(), token) {
		token = util.RandomToken(tokenLength)
		for slices.Contains(s.Events.GetAdapters(), token) || s.lockToken == token {
			token = util.RandomToken(tokenLength)
		}
	}
	s.Events.Register(token, adapter)
	return token, s.lockToken != ""
}

// Unlock unlocks the server if the token matches. If the token does not match, it does nothing.
func (s *Server) Unlock(token string) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()

	if s.lockToken != token {
		return
	}

	s.lockToken = ""
	if s.expiryTimer != nil {
		s.expiryTimer.Stop()
		s.expiryTimer = nil
	}

	// This is technically a different thing, but it's the same thing as expired yk
	_ = s.Events.Broadcast(CreateExpiredEvent(blockbucket.ExpiredEvent{}))
}

// OnDisconnect should be called when the user with that token disconnects.
func (s *Server) OnDisconnect(token string) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	s.Events.Unregister(token)

	if s.lockToken != token {
		return
	}

	// Let everyone know that the host is disconnected
	_ = s.Events.Broadcast(CreateDisconnectedEvent(blockbucket.DisconnectedEvent{}))

	if s.expiryTimer != nil {
		s.expiryTimer.Stop()
	}
	var timer *time.Timer
	timer = time.AfterFunc(reconnectDuration, func() {
		s.lockMu.Lock()
		if s.lockToken != token || s.expiryTimer != timer {
			s.lockMu.Unlock()
			return
		}
		s.lockToken = ""
		s.expiryTimer = nil
		s.lockMu.Unlock()

		_ = s.Events.Broadcast(CreateExpiredEvent(blockbucket.ExpiredEvent{}))
	})
	s.expiryTimer = timer
}

// ValidateToken reports whether token matches the current lock token.
func (s *Server) ValidateToken(token string) bool {
	s.lockMu.RLock()
	defer s.lockMu.RUnlock()

	if s.lockToken == "" || token == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(s.lockToken), []byte(token)) == 1
}

// ObjectLock acquires the striped mutex for the given object ID and returns its unlock function.
func (s *Server) ObjectLock(objectId string) func() {
	h := fnv.New32a()
	_, _ = h.Write([]byte(objectId))
	mu := &s.objectLocks[h.Sum32()%uint32(len(s.objectLocks))]
	mu.Lock()
	return mu.Unlock
}
