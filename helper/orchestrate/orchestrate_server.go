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
)

var serverLog = lutil.NewLogger("server")

// StartServer launches the game server using o.profile.Launch and blocks until it is ready,
// exits early with an error, or ctx is canceled.
// If the server exits after becoming ready, onExit is called (if non-nil).
func (o *Orchestrate) StartServer(ctx context.Context, onExit func(error)) error {
	pgo.Allow(PermServerStop)
	pgo.AllowLib("io", "log/slog", "net", "os", "os/exec", "path/filepath", "sync", "time")
	pgo.Uses(PermServerStart)

	if o.profile.Launch.BuildCommand == nil {
		return errors.New("profile does not have BuildCommand set")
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

	lc := LaunchContext{
		FilesDir:    o.filesDir(),
		RuntimesDir: o.RuntimesDir(),
		ChunkSock:   o.chunkSockPath(),
		Port:        o.port,
	}
	if o.profile.Launch.PreStart != nil {
		if err := o.profile.Launch.PreStart(ctx, lc); err != nil {
			o.procMu.Unlock()
			return fmt.Errorf("pre-start: %w", err)
		}
	}

	bin, args, env, err := o.profile.Launch.BuildCommand(lc)
	if err != nil {
		o.procMu.Unlock()
		return fmt.Errorf("build command: %w", err)
	}

	cmd := exec.Command(bin, args...)
	cmd.Dir = o.filesDir()
	cmd.Env = append(os.Environ(), env...)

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
		return fmt.Errorf("start server: %w", err)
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
			serverLog.Info(line)
			if !readyClosed && strings.Contains(line, o.profile.Launch.ReadyLine) {
				close(ready)
				readyClosed = true
			}
		}
		if err := scanner.Err(); err != nil {
			serverLog.Warn("stdout scanner error", "err", err)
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
			return fmt.Errorf("server exited before ready: %w", err)
		}
		return errors.New("server exited before ready")
	case <-ctx.Done():
		_ = o.StopServer()
		return ctx.Err()
	}
}

// StopServer gracefully stops the running server using o.profile.Launch's stop strategy,
// falling back to Kill() after StopTimeout.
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

	switch o.profile.Launch.StopStrategy {
	case StopStdin:
		if stdin != nil {
			_, _ = io.WriteString(stdin, o.profile.Launch.StopCommand)
			_ = stdin.Close()
		}
	case StopInterrupt:
		if cmd.Process != nil {
			if err := cmd.Process.Signal(os.Interrupt); err != nil {
				return fmt.Errorf("send interrupt: %w", err)
			}
		}
	default:
		return fmt.Errorf("unknown stop strategy: %v", o.profile.Launch.StopStrategy)
	}

	timer := time.NewTimer(o.profile.Launch.StopTimeout)
	defer timer.Stop()

	select {
	case err := <-done:
		return err
	case <-timer.C:
		log.Warn("server did not stop in time, killing process")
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
