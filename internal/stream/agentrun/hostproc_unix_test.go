//go:build unix

package agentrun

import (
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// registerListeningHost registers a host whose socket listens (no host
// answers it: attaching only gets as far as the dial) and returns it.
func registerListeningHost(t *testing.T, pid int) HostEntry {
	t.Helper()
	t.Setenv("XDG_RUNTIME_DIR", "")
	t.Setenv("TMPDIR", shortTempDir(t))
	dir, err := RunDir()
	if err != nil {
		t.Fatal(err)
	}
	e := HostEntry{Session: consoleID, Program: claudeProgram, PID: pid, Socket: SocketPath(dir, consoleID)}
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", e.Socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	if err := RegisterHost(e); err != nil {
		t.Fatal(err)
	}
	return e
}

// A dial that fails for another reason than nobody being there (here, no
// permission on the socket) is an error, not a gone host: a live host
// stays registered, listed and reattachable.
func TestAttachToAnUnreachableLiveHost(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores the socket's permissions")
	}
	e := registerListeningHost(t, os.Getpid())
	if err := os.Chmod(e.Socket, 0); err != nil {
		t.Fatal(err)
	}
	err := AttachHost(t.Context(), e, strings.NewReader(""), io.Discard)
	if err == nil || errors.Is(err, ErrHostGone) {
		t.Fatalf("AttachHost = %v, want an error other than ErrHostGone", err)
	}
	if _, ok := FindHost(consoleID); !ok {
		t.Fatal("the live host was unregistered")
	}
}

// The same dial failure on a host whose process ended is a gone host.
func TestAttachToAnUnreachableEndedHost(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores the socket's permissions")
	}
	ended := exec.CommandContext(t.Context(), "true")
	if err := ended.Run(); err != nil {
		t.Fatal(err)
	}
	e := registerListeningHost(t, ended.Process.Pid)
	if err := os.Chmod(e.Socket, 0); err != nil {
		t.Fatal(err)
	}
	if err := AttachHost(t.Context(), e, strings.NewReader(""), io.Discard); !errors.Is(err, ErrHostGone) {
		t.Fatalf("AttachHost = %v, want ErrHostGone", err)
	}
}
