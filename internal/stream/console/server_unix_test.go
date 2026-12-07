//go:build unix

package console

import (
	"os"
	"path/filepath"
	"testing"
)

// checkSocketPrivate checks the socket is mode 0600.
func checkSocketPrivate(t *testing.T, socket string) {
	t.Helper()
	if info, err := os.Stat(socket); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("%s: %v %v", socket, info.Mode(), err)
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
