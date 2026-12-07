//go:build unix

package console

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// shortRunDir points the per-user folder at a new short folder.
func shortRunDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "es") //nolint:usetesting // a socket's path must stay short
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	for _, name := range []string{"TMPDIR", "TMP", "TEMP", "XDG_RUNTIME_DIR"} {
		t.Setenv(name, dir)
	}
	return dir
}

// checkSocketPrivate checks the socket is mode 0600.
func checkSocketPrivate(t *testing.T, socket string) {
	t.Helper()
	if info, err := os.Stat(socket); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("%s: %v %v", socket, info.Mode(), err)
	}
}

// The socket is this user's only, and a second host of the session can't
// listen while the first does.
func TestListenOneHostPerSession(t *testing.T) {
	shortRunDir(t)
	ln, socket, release, err := listen(t.Context(), testSession)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	defer ln.Close()
	checkSocketPrivate(t, socket)
	if filepath.Dir(socket) == "" {
		t.Fatal("no folder")
	}
	if _, _, _, err := listen(t.Context(), testSession); !errors.Is(err, errSocketHeld) {
		t.Fatalf("a second listen: %v, want errSocketHeld", err)
	}
}

// The per-user folder is made 0700; one open to others is refused.
func TestRunDirIsThisUsersOnly(t *testing.T) {
	base := shortRunDir(t)
	dir, err := runDir()
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Dir(dir) != base {
		t.Fatalf("%s is not in %s", dir, base)
	}
	if info, err := os.Stat(dir); err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf("%s: %v %v", dir, info.Mode(), err)
	}
	if err := os.Chmod(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	if _, err := runDir(); err == nil {
		t.Fatal("a folder open to the group was taken")
	}
}
