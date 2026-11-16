//go:build !(darwin || dragonfly || freebsd || linux || netbsd || openbsd)

package livestream

import (
	"errors"
	"os"
	"testing"
)

// A file opened as name whose name now holds another file (a link put there
// between openFile's Lstat and its open, which follows it without
// O_NOFOLLOW) is refused; the file still at name is not.
func TestCheckOpenedRefusesAnotherFile(t *testing.T) {
	dir, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	for _, name := range []string{"a.json", "b.json"} {
		if err := dir.WriteFile(name, []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	f, err := openFile(dir, "a.json", os.O_RDONLY)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := checkOpened(dir, "a.json", f); err != nil {
		t.Fatalf("checkOpened of the file at its name: %v", err)
	}
	other, err := dir.Open("b.json")
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if err := checkOpened(dir, "a.json", other); !errors.Is(err, errNotRegular) {
		t.Fatalf("checkOpened of another file than name's: %v, want errNotRegular", err)
	}
}
