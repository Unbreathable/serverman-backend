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
	"github.com/Unbreathable/serverman-backend/helper/state"
)

var log *slog.Logger

func init() {
	if os.Getenv("MINIMUM_LOG_LEVEL") == "" {
		_ = os.Setenv("MINIMUM_LOG_LEVEL", "info")
	}
	log = lutil.NewLogger("helper")
}

func main() {
	rawURL := flag.String("url", "", "server URL (required)")
	id := flag.String("id", "", "ID of the server to pull")
	// Until account system is implemented, we just hardcode it here
	accountId := "test"
	flag.Parse()

	if *rawURL == "" || *id == "" {
		flag.Usage()
		lutil.Fatal(log, "-url and -id are required")
	}

	parsedURL, err := url.Parse(*rawURL)
	if err != nil || parsedURL.Scheme == "" || parsedURL.Host == "" {
		lutil.Fatal(log, "invalid -url", "url", *rawURL, "err", err)
	}

	configDir, err := os.UserConfigDir()
	if err != nil {
		lutil.Fatal(log, "resolve config dir", "err", err)
	}
	rootDir := filepath.Join(configDir, "serverman")
	serverDir := filepath.Join(configDir, "serverman", "servers", accountId, *id)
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
		defer connMu.Unlock()
		if controlEnc != nil {
			_ = controlEnc.Encode(ev)
		}
	}

	machine, err := CreateMachine(ctx, parsedURL, *id, rootDir, serverDir, sendEvent)
	if err != nil {
		lutil.Fatal(log, "create machine", "err", err)
	}
	defer machine.Close(context.Background())

	// Advance through initial auto states until the machine reaches a resting state.
	go func() {
		next, err := stepUntilResting(ctx, machine, input{})
		if err != nil && !errors.Is(err, state.ErrClosed) && ctx.Err() == nil {
			log.Error("state failed", "state", next, "err", err)
		}
	}()

	// Open control Unix socket and accept connections until ctx is canceled.
	sockPath := filepath.Join(serverDir, "control.sock")
	_ = os.Remove(sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		lutil.Fatal(log, "listen control socket", "path", sockPath, "err", err)
	}
	defer os.Remove(sockPath)
	stopClose := context.AfterFunc(ctx, func() { _ = ln.Close() })
	defer stopClose()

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
				go func(a Action) {
					next, err := stepUntilResting(ctx, machine, input{Action: a})
					if err != nil && !errors.Is(err, state.ErrClosed) && ctx.Err() == nil {
						log.Error("action failed", "action", a, "state", next, "err", err)
					}
				}(action)
			}
		}(conn)
	}
}
