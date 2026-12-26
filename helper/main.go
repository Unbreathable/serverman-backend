package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"

	"github.com/Liphium/lutil"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/helper/util"
)

const directoryName = "kukiage-helper"

var log *slog.Logger

func init() {
	pgo.AllowLib("os", "github.com/Liphium/lutil")
	if os.Getenv("MINIMUM_LOG_LEVEL") == "" {
		_ = os.Setenv("MINIMUM_LOG_LEVEL", "info")
	}
	log = lutil.NewLogger("helper")
}

func main() {
	pgo.AllowLib("context", "flag", "log/slog", "net", "net/url", "os", "os/signal", "path/filepath", "sync", "github.com/Liphium/lutil", "github.com/gofrs/flock")

	rawURL := flag.String("url", "", "server URL (required)")
	id := flag.String("id", "", "ID of the server to pull (required)")
	accountId := flag.String("account", "test", "UUID of the minecraft account (required)")
	token := flag.String("token", "", "auth token for the server (required)")
	dev := flag.Bool("dev", false, "developer mode (server offline mode, etc.)")
	flag.Parse()
	util.DevMode = *dev

	if *rawURL == "" || *id == "" {
		flag.Usage()
		lutil.Fatal(log, "-url, and -id are required. -account and -token should also be set when connecting to a real server.")
	}

	parsedURL, err := url.Parse(*rawURL)
	if err != nil || parsedURL.Scheme == "" || parsedURL.Host == "" {
		lutil.Fatal(log, "invalid -url", "url", *rawURL, "err", err)
	}

	configDir, err := os.UserConfigDir()
	if err != nil {
		lutil.Fatal(log, "resolve config dir", "err", err)
	}
	rootDir := filepath.Join(configDir, directoryName)
	serverDir := filepath.Join(configDir, directoryName, "servers", *accountId, *id)
	if err := os.MkdirAll(serverDir, 0o755); err != nil {
		lutil.Fatal(log, "create server dir", "dir", serverDir, "err", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var (
		connMu     sync.Mutex
		controlEnc *json.Encoder // This encoder writes straight into the socket stream (shortcut)
	)
	sendEvent := func(ev StateEvent) {
		connMu.Lock()
		if controlEnc != nil {
			_ = controlEnc.Encode(ev)
		}
		connMu.Unlock()
		if ev.State == StateError || ev.State == StateExiting {
			stop()
		}
	}

	machine, err := CreateMachine(ctx, parsedURL, *id, rootDir, serverDir, *token, sendEvent)
	if err != nil {
		lutil.Fatal(log, "create machine", "err", err)
	}
	defer machine.Close(context.Background())

	// Open control Unix socket and accept connections until ctx is canceled.
	tmpSock, err := os.CreateTemp("", "kkg-*-control.sock")
	if err != nil {
		lutil.Fatal(log, "create temp control socket path", "err", err)
	}
	sockPath := tmpSock.Name()
	_ = tmpSock.Close()
	_ = os.Remove(sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		lutil.Fatal(log, "listen control socket", "path", sockPath, "err", err)
	}
	defer os.Remove(sockPath)
	stopClose := context.AfterFunc(ctx, func() { _ = ln.Close() })
	defer stopClose()

	_ = json.NewEncoder(os.Stdout).Encode(struct {
		Path string `json:"path"`
	}{Path: sockPath})

	log.Info("control socket listening", "path", sockPath)
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				break
			}
			log.Error("accept control conn", "err", err)
			continue
		}
		connMu.Lock()
		if controlEnc != nil {
			connMu.Unlock()
			log.Error("only one connection allowed")
			conn.Close()
			continue
		}
		controlEnc = json.NewEncoder(conn)
		_ = controlEnc.Encode(StateEvent{State: machine.Current()})
		connMu.Unlock()

		go func(c net.Conn) {
			defer func() {
				connMu.Lock()
				controlEnc = nil
				connMu.Unlock()
				c.Close()
			}()

			scanner := bufio.NewScanner(c)
			for scanner.Scan() {
				action := Action(strings.TrimSpace(scanner.Text()))
				if action == "" {
					continue
				}
				machine.Emit(input{Action: action})
			}
		}(conn)
	}
}
