package agentrun

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

// A host that dies while this terminal's connection waits in its backlog
// resets it (on Linux; macOS ends it) before saying anything: that host
// is gone too.
func TestAttachToAHostThatDiesWhileConnecting(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", "")
	t.Setenv("TMPDIR", shortTempDir(t))
	dir, err := RunDir()
	if err != nil {
		t.Fatal(err)
	}
	socket := SocketPath(dir, consoleID)
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	go func() { time.Sleep(200 * time.Millisecond); _ = ln.Close() }() // never accepted
	in, typed := io.Pipe()                                             // nothing typed
	t.Cleanup(func() { _ = typed.Close() })
	err = Attach(t.Context(), socket, "an agent", claudeProgram, in, io.Discard)
	if !errors.Is(err, ErrHostGone) {
		t.Fatalf("Attach = %v, want ErrHostGone", err)
	}
}
