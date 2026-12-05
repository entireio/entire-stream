//go:build unix

package console

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// A lookup creates nothing: existingRunDir finds the per-user folder runDir
// made, and without one says it doesn't exist.
func TestExistingRunDirCreatesNothing(t *testing.T) {
	base := t.TempDir()
	t.Setenv("TMPDIR", base)
	t.Setenv("XDG_RUNTIME_DIR", base)
	if _, err := existingRunDir(); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("no folder yet: %v", err)
	}
	if entries, err := os.ReadDir(base); err != nil || len(entries) != 0 {
		t.Fatalf("the lookup made %v (%v)", entries, err)
	}
	dir, err := runDir()
	if err != nil {
		t.Fatal(err)
	}
	if found, err := existingRunDir(); err != nil || found != dir {
		t.Fatalf("existingRunDir = %s, %v; want %s", found, err, dir)
	}
}

// A per-user folder so deep that the socket's path is past what the
// system binds is refused before binding, with the folder and the variable
// that moves it; a path of exactly the longest length binds.
func TestListenSaysTheSocketPathIsTooLong(t *testing.T) {
	for _, over := range []int{0, 1} {
		base := shortRunDir(t)
		probe, err := runDir()
		if err != nil {
			t.Fatal(err)
		}
		pad := maxSocketPath + over - len(socketPath(probe, testSession)) - 1 // -1: the separator
		if pad < 1 {
			t.Fatalf("the short folder is already %d bytes", len(probe))
		}
		deep := filepath.Join(base, strings.Repeat("d", pad))
		if err := os.Mkdir(deep, 0o700); err != nil {
			t.Fatal(err)
		}
		for _, name := range strings.Fields("TMPDIR XDG_RUNTIME_DIR") {
			t.Setenv(name, deep)
		}
		ln, socket, release, err := listen(t.Context(), testSession)
		if over == 0 {
			if err != nil {
				t.Fatalf("a socket path of %d bytes: %v", len(socket), err)
			}
			release()
			_ = ln.Close()
			continue
		}
		fix := "set TMPDIR to a shorter folder"
		if runtime.GOOS == "linux" {
			fix = "set XDG_RUNTIME_DIR to a shorter folder"
		}
		dir, _ := runDir() //nolint:errcheck // made above
		if err == nil {
			release()
			_ = ln.Close()
			t.Fatal("a socket path past the limit was taken")
		}
		for _, want := range []string{"socket path is too long", dir, fix} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("%v\ndoesn't say %q", err, want)
			}
		}
		if strings.Contains(err.Error(), "invalid argument") {
			t.Fatalf("the bind's own error: %v", err)
		}
	}
}
