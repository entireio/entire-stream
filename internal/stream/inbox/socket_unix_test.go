//go:build darwin || linux

package inbox

import (
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// A socket listens under the PID, moves to the session's name, hands on
// each non-empty line a connection sends, and is gone once closed.
func TestSocket(t *testing.T) {
	// A short folder: t.TempDir is often too long for a socket path.
	dir, err := os.MkdirTemp("/tmp", "inbox") //nolint:usetesting // t.TempDir is too long for a socket path on macOS
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	defer func(old func() (string, error)) { root = old }(root)
	root = func() (string, error) { return filepath.Join(dir, "inbox"), nil }

	s, err := Open(func(string) {})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if want := filepath.Join(dir, "inbox", strconv.Itoa(os.Getpid())+".sock"); s.Path() != want {
		t.Fatalf("Path = %s, want %s", s.Path(), want)
	}
	s.SetSession("0a1b2c3d-session")
	path := filepath.Join(dir, "inbox", "0a1b2c3d-session.sock")
	if s.Path() != path {
		t.Fatalf("Path = %s after SetSession, want %s", s.Path(), path)
	}

	c, err := (&net.Dialer{}).DialContext(t.Context(), "unix", path)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	if _, err := c.Write([]byte("one\n\ntwo\n")); err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	for _, want := range []string{"one", "two"} {
		select {
		case got := <-s.Messages():
			if got != want {
				t.Fatalf("message %q, want %q", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("no message %q", want)
		}
	}

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Fatalf("the socket is still there after Close: %v", err)
	}
}
