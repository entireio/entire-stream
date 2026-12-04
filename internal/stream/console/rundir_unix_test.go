//go:build unix

package console

import (
	"errors"
	"io/fs"
	"os"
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
