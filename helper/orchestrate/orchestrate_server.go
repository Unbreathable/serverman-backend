package orchestrate

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/Liphium/lutil"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/helper/util"
)

var mcLog = lutil.NewLogger("minecraft")

const serverStopTimeout = 20 * time.Second

// StartServer launches the Minecraft Fabric server and blocks until it logs "Done ("
// (ready for players), exits early with an error, or ctx is canceled.
// If the server exits after becoming ready, onExit is called (if non-nil).
func (o *Orchestrate) StartServer(ctx context.Context, onExit func(error)) error {
	pgo.Allow(PermServerPropertiesWrite, PermServerStop)
	pgo.AllowLib("io", "log/slog", "net", "os", "os/exec", "path/filepath", "sync", "time")
	pgo.Uses(PermServerStart)

	if o.javaBin == "" || o.serverJar == "" {
		return errors.New("server not set up: call SetupServer first")
	}

	o.procMu.Lock()
	if o.proc != nil {
		o.procMu.Unlock()
		return errors.New("server is already running")
	}

	// Secure a port
	srv, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		o.procMu.Unlock()
		return errors.New("can't open socket")
	}
	port := srv.Addr().(*net.TCPAddr).Port
	srv.Close()
	o.port = uint(port)

	// Edit server properties to have proper values
	if err := o.EditServerProperties(map[string]string{
		"server-port": fmt.Sprintf("%d", port),
		"white-list":  "false",
	}); err != nil {
		o.procMu.Unlock()
		return fmt.Errorf("edit server properties: %w", err)
	}

	// In dev mode: offline mode false
	if util.DevMode {
		if err := o.EditServerProperties(map[string]string{
			"online-mode": "false",
		}); err != nil {
			o.procMu.Unlock()
			return fmt.Errorf("edit server properties: %w", err)
		}
	}

	cmd := exec.Command(o.javaBin, "-Xms1G", "-Xmx4G", "-jar", o.serverJar, "nogui")
	cmd.Dir = o.filesDir()
	cmd.Env = append(os.Environ(), "SERVERMAN_CHUNK_SOCK="+o.chunkSockPath())

	stdin, err := cmd.StdinPipe()
	if err != nil {
		o.procMu.Unlock()
		return fmt.Errorf("stdin pipe: %w", err)
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		o.procMu.Unlock()
		return fmt.Errorf("stdout pipe: %w", err)
	}
	cmd.Stderr = cmd.Stdout

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		o.procMu.Unlock()
		return fmt.Errorf("start java: %w", err)
	}

	done := make(chan error, 1)
	ready := make(chan struct{})
	o.proc = cmd
	o.procStdin = stdin
	o.procDone = done
	o.procMu.Unlock()

	go func() {
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
		readyClosed := false
		for scanner.Scan() {
			line := scanner.Text()
			mcLog.Info(line)
			if !readyClosed && strings.Contains(line, "Done (") {
				close(ready)
				readyClosed = true
			}
		}
		_, _ = io.Copy(io.Discard, stdout)
		waitErr := cmd.Wait()
		done <- waitErr
		close(done)

		o.procMu.Lock()
		if o.proc == cmd {
			o.proc = nil
			o.procStdin = nil
		}
		o.procMu.Unlock()

		if readyClosed && onExit != nil {
			onExit(waitErr)
		}
	}()

	select {
	case <-ready:
		return nil
	case err := <-done:
		if err != nil {
			return fmt.Errorf("minecraft server exited before ready: %w", err)
		}
		return errors.New("minecraft server exited before ready")
	case <-ctx.Done():
		_ = o.StopServer()
		return ctx.Err()
	}
}

// StopServer gracefully stops the running Minecraft server by sending "stop\n" to stdin,
// waiting up to serverStopTimeout before falling back to Kill().
func (o *Orchestrate) StopServer() error {
	pgo.AllowLib("sync", "io", "time", "log/slog", "os")
	pgo.Uses(PermServerStop)

	o.procMu.Lock()
	cmd := o.proc
	stdin := o.procStdin
	done := o.procDone
	o.procMu.Unlock()

	if cmd == nil || done == nil {
		return nil
	}

	if stdin != nil {
		_, _ = io.WriteString(stdin, "stop\n")
		_ = stdin.Close()
	}

	timer := time.NewTimer(serverStopTimeout)
	defer timer.Stop()

	select {
	case err := <-done:
		return err
	case <-timer.C:
		log.Warn("minecraft server did not stop in time, killing process")
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		return <-done
	}
}

// FlushUploads flushes all syncers (submitting any debounced changes) and then
// flushes the uploader and waits for all in-flight uploads to finish.
func (o *Orchestrate) FlushUploads(ctx context.Context) error {
	pgo.Allow(PermUploadFlush, PermUpload)
	pgo.AllowLib("sync", "time", "github.com/Unbreathable/serverman-backend/helper/util")

	var firstErr error
	for _, s := range o.syncers {
		if err := s.Flush(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if o.uploader != nil {
		o.uploader.Flush(ctx)
	}
	return firstErr
}
