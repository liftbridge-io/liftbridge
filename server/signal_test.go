//go:build !windows

package server

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const signalHelperEnv = "LIFTBRIDGE_SIGNAL_TEST_HELPER"

// TestSignalHelperProcess isn't a real test: it's the server process the
// signal tests start (re-executing the test binary) and send signals to,
// since the handler exits the process.
func TestSignalHelperProcess(t *testing.T) {
	mode := os.Getenv(signalHelperEnv)
	if mode == "" {
		t.Skip("helper process for signal tests")
	}
	dataDir := os.Getenv(signalHelperEnv + "_DIR")
	routePort, err := strconv.Atoi(os.Getenv(signalHelperEnv + "_ROUTE_PORT"))
	if err != nil {
		fmt.Println("ERROR", err)
		os.Exit(3)
	}
	config := getTestConfig("a", true, 0)
	// A free route port, so the helper doesn't collide with test servers.
	config.Clustering.Listen.Port = routePort
	config.Clustering.Seeds = nil
	config.DataDir = filepath.Join(dataDir, "data")
	config.LogSilent = false
	config.Telemetry.Enabled = false
	config.DisableSignalHandling = mode == "no-signals"

	server := New(config)
	if err := server.Start(); err != nil {
		fmt.Println("ERROR", err)
		os.Exit(3)
	}
	if mode == "slow-stop" {
		// A server goroutine that never exits keeps Stop waiting at its end.
		server.startGoroutine(func() { select {} })
	}
	fmt.Println("READY")
	select {}
}

func freePort(t *testing.T) int {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// lockedBuffer collects a process's output; safe to read while it's written.
type lockedBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type signalHelper struct {
	cmd    *exec.Cmd
	output *lockedBuffer
	done   chan struct{}
}

// startSignalHelper starts the helper server process and waits until it's
// ready. The process is killed when the test ends if it's still running.
func startSignalHelper(t *testing.T, mode string) *signalHelper {
	cmd := exec.Command(os.Args[0], "-test.run=^TestSignalHelperProcess$", "-test.v",
		"-test.timeout=2m")
	cmd.Env = append(os.Environ(),
		signalHelperEnv+"="+mode,
		signalHelperEnv+"_DIR="+t.TempDir(),
		fmt.Sprintf("%s_ROUTE_PORT=%d", signalHelperEnv, freePort(t)),
	)
	h := &signalHelper{cmd: cmd, output: &lockedBuffer{}, done: make(chan struct{})}
	// With a non-file writer, Wait waits for output copying to finish, so no
	// output written before exit is lost.
	cmd.Stdout = h.output
	cmd.Stderr = h.output
	require.NoError(t, cmd.Start())
	go func() {
		cmd.Wait()
		close(h.done)
	}()
	t.Cleanup(func() {
		select {
		case <-h.done:
		default:
			cmd.Process.Kill()
			<-h.done
		}
	})
	h.waitOutput(t, "READY", 30*time.Second)
	return h
}

// waitOutput waits until the helper's output contains s.
func (h *signalHelper) waitOutput(t *testing.T, s string, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for !strings.Contains(h.output.String(), s) {
		select {
		case <-h.done:
			t.Fatalf("helper exited before printing %q:\n%s", s, h.output.String())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("helper didn't print %q within %s:\n%s", s, timeout, h.output.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitExit waits for the helper to exit and returns its state.
func (h *signalHelper) waitExit(t *testing.T, timeout time.Duration) *os.ProcessState {
	select {
	case <-h.done:
		return h.cmd.ProcessState
	case <-time.After(timeout):
		t.Fatalf("helper didn't exit within %s:\n%s", timeout, h.output.String())
		return nil
	}
}

// Ensure SIGTERM (what Docker, Kubernetes and systemd send) and SIGINT shut
// the server down gracefully: exit code 0, rather than being killed by the
// signal's default action.
func TestSignalGracefulShutdown(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGINT} {
		t.Run(sig.String(), func(t *testing.T) {
			h := startSignalHelper(t, "normal")
			require.NoError(t, h.cmd.Process.Signal(sig))
			state := h.waitExit(t, 30*time.Second)
			require.True(t, state.Exited(), "killed by signal instead of exiting:\n%s", h.output.String())
			require.Equal(t, 0, state.ExitCode(), h.output.String())
			require.Contains(t, h.output.String(), "shutting down gracefully")
		})
	}
}

// Ensure a second SIGTERM while shutting down forces an immediate exit with a
// non-zero code, instead of waiting for a slow shutdown.
func TestSignalSecondSignalForcesExit(t *testing.T) {
	h := startSignalHelper(t, "slow-stop")
	require.NoError(t, h.cmd.Process.Signal(syscall.SIGTERM))
	h.waitOutput(t, "shutting down gracefully", 10*time.Second)
	require.NoError(t, h.cmd.Process.Signal(syscall.SIGTERM))
	state := h.waitExit(t, 10*time.Second)
	require.True(t, state.Exited(), "killed by signal instead of exiting:\n%s", h.output.String())
	require.Equal(t, 1, state.ExitCode(), h.output.String())
	require.Contains(t, h.output.String(), "exiting immediately")
}

// Ensure SIGHUP on a server without authorization configured doesn't crash
// it (it used to dereference a nil enforcer).
func TestSignalHUPWithoutAuthorization(t *testing.T) {
	h := startSignalHelper(t, "normal")
	require.NoError(t, h.cmd.Process.Signal(syscall.SIGHUP))
	h.waitOutput(t, "authorization is not enabled", 10*time.Second)
	require.NoError(t, h.cmd.Process.Signal(syscall.SIGTERM))
	state := h.waitExit(t, 30*time.Second)
	require.True(t, state.Exited(), h.output.String())
	require.Equal(t, 0, state.ExitCode(), h.output.String())
}

// Ensure DisableSignalHandling leaves signals to the embedding application:
// the server installs no handler, so SIGTERM gets its default action.
func TestSignalHandlingDisabled(t *testing.T) {
	h := startSignalHelper(t, "no-signals")
	require.NoError(t, h.cmd.Process.Signal(syscall.SIGTERM))
	state := h.waitExit(t, 10*time.Second)
	require.False(t, state.Exited(), "server handled SIGTERM despite DisableSignalHandling:\n%s", h.output.String())
	require.NotContains(t, h.output.String(), "shutting down gracefully")
}

// Ensure SIGHUPs delivered while the server starts, and right after, don't
// race with the authorization enforcer being set up (run with -race). The
// handler reads Server.authzEnforcer, which startAPIServer assigns.
func TestSignalHUPDuringStartupWithAuthorization(t *testing.T) {
	defer cleanupStorage(t)

	// SIGHUP terminates the process unless something is subscribed to it, so
	// subscribe before sending any, whenever the server's own handler is
	// installed.
	guard := make(chan os.Signal, 1)
	signal.Notify(guard, syscall.SIGHUP)
	defer signal.Stop(guard)

	s := New(authzTestConfig(t))
	t.Cleanup(func() { s.Stop() })

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			syscall.Kill(os.Getpid(), syscall.SIGHUP)
			time.Sleep(time.Millisecond)
		}
	}()

	err := s.Start()
	// Keep signalling after Start so the handler runs at least once.
	time.Sleep(200 * time.Millisecond)
	close(stop)
	<-done
	require.NoError(t, err)
}
