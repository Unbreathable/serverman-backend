package servers

import (
	"crypto/subtle"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/Liphium/lutil"
	"github.com/Liphium/neoroute/v2"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/util"
	"github.com/Unbreathable/serverman-backend/blockbucket"
)

var (
	PermServerHostLock = pgo.Perm()
	PermServerReady    = pgo.Perm()
)

var log = lutil.NewLogger("servers")

const AccountServerLimit = 5
const tokenLength = 32
const reconnectDuration = 30 * time.Second

type Server struct {
	ID      string
	VM      *blockbucket.VersionManager
	Storage blockbucket.Storage
	Events  *neoroute.AdapterRegistry

	lockMu      sync.RWMutex
	lockToken   string
	ready       bool
	expiryTimer *time.Timer
	objectLocks [256]sync.Mutex

	BridgeRegistry *neoroute.AdapterRegistry
}

func NewServer(id string, serverDir string) (*Server, error) {
	pgo.Allow(blockbucket.PermVersionsClose)
	pgo.AllowLib("os", "path/filepath", "github.com/Liphium/neoroute/v2", "github.com/Unbreathable/serverman-backend/blockbucket")
	if err := os.MkdirAll(serverDir, 0o755); err != nil {
		return nil, err
	}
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
		ID:             id,
		VM:             vm,
		Storage:        str,
		Events:         neoroute.NewAdapterRegistry(),
		BridgeRegistry: neoroute.NewAdapterRegistry(),
	}, nil
}

func (s *Server) Close() {
	pgo.Allow(blockbucket.PermStorageClose, blockbucket.PermVersionsClose, PermBridgeClose)
	pgo.AllowLib("github.com/Liphium/neoroute/v2", "github.com/Unbreathable/serverman-backend/blockbucket")
	_ = s.VM.Close()
	_ = s.Storage.Close()
	s.CloseBridge()
	s.Events.DisconnectAll()
}

// Lock locks the server to one user, returning whether we used the token to lock.
func (s *Server) Lock(token string, adapter neoroute.Adapter) bool {
	pgo.Allow(PermBridgeOpen)
	pgo.AllowLib("sync", "time", "github.com/Liphium/neoroute/v2")
	pgo.Uses(PermServerHostLock)
	s.lockMu.Lock()
	defer s.lockMu.Unlock()

	if s.lockToken != "" && s.lockToken != token {
		return false
	}

	s.lockToken = token
	s.OpenBridge(adapter)
	if s.expiryTimer != nil {
		_ = s.Events.Broadcast(CreateReconnectedEvent(blockbucket.ReconnectedEvent{}))
		s.expiryTimer.Stop()
		s.expiryTimer = nil
	} else {
		s.ready = false
		_ = s.Events.Broadcast(CreateHostingStartedEvent(blockbucket.HostingStartedEvent{}))
	}
	return true
}

// MarkReady marks the server as ready if token matches the current host, and broadcasts ServerReadyEvent.
func (s *Server) MarkReady(token string) bool {
	pgo.AllowLib("crypto/subtle", "sync", "github.com/Liphium/neoroute/v2")
	pgo.Uses(PermServerReady)
	s.lockMu.Lock()
	if s.lockToken == "" || subtle.ConstantTimeCompare([]byte(s.lockToken), []byte(token)) != 1 {
		s.lockMu.Unlock()
		return false
	}
	s.ready = true
	s.lockMu.Unlock()

	_ = s.Events.Broadcast(CreateServerReadyEvent(blockbucket.ServerReadyEvent{}))
	return true
}

// OnConnect registers the provided token and adapter, generating a new token if empty or already taken.
// Returns the assigned token, whether the server is hosted & ready, and whether a host is still starting up.
func (s *Server) OnConnect(token string, adapter neoroute.Adapter) (string, bool, bool) {
	pgo.AllowLib("crypto/rand", "sync", "github.com/Liphium/neoroute/v2", "github.com/Unbreathable/serverman-backend/backend/util")
	s.lockMu.Lock()
	defer s.lockMu.Unlock()

	// Generate a new token for the user if there isn't one or it's already taken
	if token == "" || slices.Contains(s.Events.GetAdapters(), token) {
		token = util.RandomToken(tokenLength)
		for slices.Contains(s.Events.GetAdapters(), token) || s.lockToken == token {
			token = util.RandomToken(tokenLength)
		}
	}
	s.Events.Register(token, adapter)
	hosted := s.lockToken != "" && s.ready
	waiting := s.lockToken != "" && !s.ready
	return token, hosted, waiting
}

// Unlock unlocks the server if the token matches. If the token does not match, it does nothing.
func (s *Server) Unlock(token string) {
	pgo.Allow(PermBridgeClose)
	pgo.AllowLib("sync", "time", "github.com/Liphium/neoroute/v2")
	pgo.Uses(PermServerHostLock)
	s.lockMu.Lock()
	defer s.lockMu.Unlock()

	if s.lockToken != token {
		return
	}

	s.lockToken = ""
	s.ready = false
	s.CloseBridge()
	if s.expiryTimer != nil {
		s.expiryTimer.Stop()
		s.expiryTimer = nil
	}

	// This is technically a different thing, but it's the same thing as expired yk
	_ = s.Events.Broadcast(CreateExpiredEvent(blockbucket.ExpiredEvent{}))
}

// OnDisconnect should be called when the user with that token disconnects.
func (s *Server) OnDisconnect(id string, token string) {
	pgo.Allow(PermBridgeAbort)
	pgo.AllowLib("sync", "time", "github.com/Liphium/neoroute/v2")
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	s.Events.Unregister(token)
	s.AbortBridgeConn(id)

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
		s.ready = false
		s.expiryTimer = nil
		s.CloseBridge()
		s.lockMu.Unlock()

		_ = s.Events.Broadcast(CreateExpiredEvent(blockbucket.ExpiredEvent{}))
	})
	s.expiryTimer = timer
}

// ValidateToken reports whether token matches the current lock token.
func (s *Server) ValidateToken(token string) bool {
	pgo.AllowLib("crypto/subtle", "sync")
	s.lockMu.RLock()
	defer s.lockMu.RUnlock()

	if s.lockToken == "" || token == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(s.lockToken), []byte(token)) == 1
}

// ObjectLock acquires the striped mutex for the given object ID and returns its unlock function.
func (s *Server) ObjectLock(objectId string) func() {
	pgo.AllowLib("sync")
	h := fnv.New32a()
	_, _ = h.Write([]byte(objectId))
	mu := &s.objectLocks[h.Sum32()%uint32(len(s.objectLocks))]
	mu.Lock()
	return mu.Unlock
}
