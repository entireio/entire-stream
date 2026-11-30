//go:build darwin || linux

package inbox

import (
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// shortRoot points root at a short folder: t.TempDir is often too long for
// a socket path on macOS.
func shortRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "inbox") //nolint:usetesting // t.TempDir is too long for a socket path on macOS
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	old := root
	t.Cleanup(func() { root = old })
	root = func() (string, error) { return filepath.Join(dir, "inbox"), nil }
	return filepath.Join(dir, "inbox")
}

// A socket listens only once its session is known, at the session's name,
// hands on each non-empty line a connection sends, moves with the session,
// and is gone once closed.
func TestSocket(t *testing.T) {
	dir := shortRoot(t)
	s, err := Open(func(string) {})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if entries, _ := os.ReadDir(dir); s.Path() != "" || len(entries) != 0 { //nolint:errcheck // an unreadable folder fails below
		t.Fatalf("listening (%q, %d files) before a session is known", s.Path(), len(entries))
	}
	s.SetSession("0a1b2c3d-session")
	path := filepath.Join(dir, "0a1b2c3d-session.sock")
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

	s.SetSession("next-session") // the run moved on (/new)
	next := filepath.Join(dir, "next-session.sock")
	if _, err := os.Lstat(path); !os.IsNotExist(err) || !live(next) {
		t.Fatalf("after the next session: old socket %v, new one live %v", err, live(next))
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(next); !os.IsNotExist(err) {
		t.Fatalf("the socket is still there after Close: %v", err)
	}
}

// A socket doesn't take the name of one another run still listens on, and
// closing it leaves that one in place.
func TestSocketLeavesAnotherRunsSocket(t *testing.T) {
	shortRoot(t)
	first, err := Open(func(string) {})
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	first.SetSession("same-session")
	second, err := Open(func(string) {})
	if err != nil {
		t.Fatal(err)
	}
	second.SetSession("same-session")
	if second.Path() != "" {
		t.Fatalf("the second socket listens on %s, over the first's", second.Path())
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	if !live(first.Path()) {
		t.Fatalf("the first socket %s no longer answers", first.Path())
	}
}
