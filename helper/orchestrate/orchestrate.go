package orchestrate

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	"github.com/Liphium/lutil"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/Unbreathable/serverman-backend/helper/connector"
)

var (
	PermServerSetup           = pgo.Perm()
	PermServerStart           = pgo.Perm()
	PermServerStop            = pgo.Perm()
	PermServerSync            = pgo.Perm()
	PermServerPropertiesWrite = pgo.Perm()
)

var log = lutil.NewLogger("orchestrate")

type Orchestrate struct {
	ctx       context.Context
	url       *url.URL
	serverId  string
	serverDir string
	rootDir   string
	chunkSock string
	token     string
	conn      *connector.FileStreamConnector

	vm         *blockbucket.VersionManager
	storage    blockbucket.Storage
	downloader *Downloader
	uploader   *Uploader

	profile     Profile
	isAssetPath map[string]bool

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

func NewOrchestrate(ctx context.Context, baseURL *url.URL, serverId, serverDir, rootDir, token string, conn *connector.FileStreamConnector, profile Profile, onError func(error)) (*Orchestrate, error) {
	pgo.Allow(blockbucket.PermStorageClose, blockbucket.PermVersionsClose)
	pgo.AllowLib("context", "net/url", "os", "path/filepath", "resty.dev/v3", "sync", "github.com/Liphium/lutil", "github.com/Unbreathable/serverman-backend/blockbucket", "github.com/Unbreathable/serverman-backend/helper/util", "golang.org/x/sync/semaphore")

	if err := os.MkdirAll(serverDir, 0o755); err != nil {
		return nil, fmt.Errorf("create server dir: %w", err)
	}

	vm, err := blockbucket.NewVersionManager(filepath.Join(serverDir, "versions.db"))
	if err != nil {
		return nil, fmt.Errorf("version manager: %w", err)
	}
	storage, err := blockbucket.NewBadgerStorage(filepath.Join(serverDir, "storage"))
	if err != nil {
		_ = vm.Close()
		return nil, fmt.Errorf("badger storage: %w", err)
	}

	tmpSock, err := os.CreateTemp("", "kkg-*-chunks.sock")
	if err != nil {
		_ = storage.Close()
		_ = vm.Close()
		return nil, fmt.Errorf("create temp chunks socket path: %w", err)
	}
	chunkSock := tmpSock.Name()
	_ = tmpSock.Close()
	_ = os.Remove(chunkSock)

	objURL := objectsBaseUrl(baseURL, serverId)
	return &Orchestrate{
		ctx:         ctx,
		url:         baseURL,
		serverId:    serverId,
		serverDir:   serverDir,
		rootDir:     rootDir,
		chunkSock:   chunkSock,
		token:       token,
		conn:        conn,
		vm:          vm,
		storage:     storage,
		downloader:  NewDownloader(objURL, token, storage),
		uploader:    NewUploader(objURL, token, storage, vm, time.Minute),
		isAssetPath: map[string]bool{},
		onError:     onError,
	}, nil
}

func (o *Orchestrate) RuntimesDir() string {
	return filepath.Join(o.rootDir, "runtimes")
}

func (o *Orchestrate) IsAssetPath(path string) bool {
	pgo.AllowLib("path/filepath")

	rel, err := filepath.Rel(o.filesDir(), path)
	if err != nil {
		return false
	}
	return o.isAssetPath[filepath.ToSlash(filepath.Clean(rel))]
}

func (o *Orchestrate) Port() uint {
	pgo.AllowLib("sync")

	o.procMu.Lock()
	defer o.procMu.Unlock()
	return o.port
}

// objectsBaseUrl converts the server WS/HTTP URL into http(s)://host/servers/<id>/objects.
func objectsBaseUrl(u *url.URL, serverId string) *url.URL {
	pgo.AllowLib("net/url")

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
	pgo.AllowLib("path/filepath")

	return filepath.Join(o.serverDir, "files")
}

func (o *Orchestrate) chunkSockPath() string {
	return o.chunkSock
}

func (o *Orchestrate) Close() {
	pgo.AllowLib("sync")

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
	})
}
