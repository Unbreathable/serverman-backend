package main

import (
	"context"
	"errors"
	"flag"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/Liphium/lutil"
	"github.com/Unbreathable/serverman-backend/helper/state"
)

var log = lutil.NewLogger("helper")

func main() {
	rawURL := flag.String("url", "", "server URL")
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
	q := parsedURL.Query()
	q.Set("id", *id)
	parsedURL.RawQuery = q.Encode()

	configDir, err := os.UserConfigDir()
	if err != nil {
		lutil.Fatal(log, "resolve config dir", "err", err)
	}
	serverDir := filepath.Join(configDir, "serverman", accountId, *id)
	if err := os.MkdirAll(serverDir, 0o755); err != nil {
		lutil.Fatal(log, "create server dir", "dir", serverDir, "err", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	machine, err := CreateMachine(ctx, parsedURL, serverDir)
	if err != nil {
		lutil.Fatal(log, "create machine", "err", err)
	}
	defer machine.Close(context.Background())

	for {
		next, err := machine.Send(ctx, input{})
		if errors.Is(err, state.ErrClosed) || ctx.Err() != nil {
			break
		}
		if err != nil {
			log.Error("state failed", "state", next, "err", err)
		}
	}
}
