//go:build unix

package console

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// SIGTERM or SIGHUP to the command (its terminal closed) ends its attach
// at once, so the terminal's raw mode is restored on the way out; the
// session's host is told by the connection closing.
func TestAttachEndsOnTermination(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "es") //nolint:usetesting // a socket's path must stay short
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "s")
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err == nil {
			accepted <- c
		}
	}()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	h := &StartedHost{program: claudeNames.Program, socket: socket, ctx: ctx, stop: cancel, logPath: filepath.Join(dir, "log")}
	out := &lockedBuffer{}
	result := make(chan error, 1)
	go func() { result <- h.Attach(blockedReader{}, out) }()
	conn := <-accepted
	defer conn.Close()
	// The view is up once it has read from the connection's other end:
	// Attach registered its signals before it dialed.
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err == nil || !strings.Contains(err.Error(), "hangup") {
			t.Fatalf("Attach returned %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Attach went on after SIGHUP")
	}
}

// blockedReader is a terminal's input that never has anything.
type blockedReader struct{}

func (blockedReader) Read([]byte) (int, error) { select {} }
