package orchestrate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	"github.com/Liphium/lutil"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/Unbreathable/serverman-backend/helper/connector"
	"github.com/gofrs/flock"
)

var (
	ErrSyncLocked = errors.New("server directory is already locked by another instance")
)

var log = lutil.NewLogger("orchestrate")

type Orchestrate struct {
	ctx       context.Context
	url       *url.URL
	serverId  string
	serverDir string
	chunkSock string
	token     string
	conn      *connector.FileStreamConnector

	vm         *blockbucket.VersionManager
	storage    blockbucket.Storage
	downloader *Downloader
	uploader   *Uploader
	lock       *flock.Flock

	javaBin   string
	serverJar string

	procMu    sync.Mutex
	proc      *exec.Cmd
	procStdin io.WriteCloser
	procDone  chan error
	port      uint

	bridgeMu     sync.Mutex
	bridgeClosed bool
	bridgeConns  map[string]*hostBridgeConn

	syncers    []Syncer
	syncCtx    context.Context
	syncCancel context.CancelFunc

	errorOnce sync.Once
	onError   func(error)
	closeOnce sync.Once
}

func NewOrchestrate(ctx context.Context, baseURL *url.URL, serverId, serverDir, token string, conn *connector.FileStreamConnector, onError func(error)) (*Orchestrate, error) {
	if err := os.MkdirAll(serverDir, 0o755); err != nil {
		return nil, fmt.Errorf("create server dir: %w", err)
	}

	fileLock := flock.New(filepath.Join(serverDir, "sync.lock"))
	locked, err := fileLock.TryLock()
	if err != nil {
		return nil, fmt.Errorf("acquire sync.lock: %w", err)
	}
	if !locked {
		return nil, ErrSyncLocked
	}

	vm, err := blockbucket.NewVersionManager(filepath.Join(serverDir, "versions.db"))
	if err != nil {
		_ = fileLock.Unlock()
		return nil, fmt.Errorf("version manager: %w", err)
	}
	storage, err := blockbucket.NewBadgerStorage(filepath.Join(serverDir, "storage"))
	if err != nil {
		_ = vm.Close()
		_ = fileLock.Unlock()
		return nil, fmt.Errorf("badger storage: %w", err)
	}

	tmpSock, err := os.CreateTemp("", "kkg-*-chunks.sock")
	if err != nil {
		_ = storage.Close()
		_ = vm.Close()
		_ = fileLock.Unlock()
		return nil, fmt.Errorf("create temp chunks socket path: %w", err)
	}
	chunkSock := tmpSock.Name()
	_ = tmpSock.Close()
	_ = os.Remove(chunkSock)

	objURL := objectsBaseUrl(baseURL, serverId)
	return &Orchestrate{
		ctx:        ctx,
		url:        baseURL,
		serverId:   serverId,
		serverDir:  serverDir,
		chunkSock:  chunkSock,
		token:      token,
		conn:       conn,
		vm:         vm,
		storage:    storage,
		downloader: NewDownloader(objURL, token, storage),
		uploader:   NewUploader(objURL, token, storage, vm, time.Minute),
		lock:       fileLock,
		onError:    onError,
	}, nil
}

func (o *Orchestrate) Port() uint {
	o.procMu.Lock()
	defer o.procMu.Unlock()
	return o.port
}

// objectsBaseUrl converts the server WS/HTTP URL into http(s)://host/servers/<id>/objects.
func objectsBaseUrl(u *url.URL, serverId string) *url.URL {
	base := *u
	switch base.Scheme {
	case "ws":
		base.Scheme = "http"
	case "wss":
		base.Scheme = "https"
	}
	base.Path = ""
	base.RawPath = ""
	base.RawQuery = ""
	return base.JoinPath("servers", serverId, "objects")
}

func (o *Orchestrate) filesDir() string {
	return filepath.Join(o.serverDir, "files")
}

func (o *Orchestrate) chunkSockPath() string {
	return o.chunkSock
}

func (o *Orchestrate) Close() {
	o.closeOnce.Do(func() {
		_ = o.StopServer()
		o.closeBridge()
		if o.syncCancel != nil {
			o.syncCancel()
			o.syncCancel = nil
		}
		if o.downloader != nil {
			_ = o.downloader.Close()
			o.downloader = nil
		}
		if o.uploader != nil {
			_ = o.uploader.Close()
			o.uploader = nil
		}
		if o.vm != nil {
			_ = o.vm.Close()
			o.vm = nil
		}
		if o.storage != nil {
			_ = o.storage.Close()
			o.storage = nil
		}
		if o.lock != nil {
			_ = o.lock.Unlock()
			o.lock = nil
		}
	})
}
