package localfs

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// An agent's atomic rewrite (a rename over the file) landing between
// OpenRead's inspection and its open is tried again, and the file opened is
// the one at the path; one that keeps landing fails after openTries tries.
func TestOpenReadRetriesAReplaceRacingTheOpen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "session.jsonl")
	write := func(name, data string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("session.jsonl", "v0\n")
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	for _, tt := range []struct {
		races int // renames landing in a try
		want  string
	}{{0, "v0\n"}, {1, "v1\n"}, {openTries - 1, "v3\n"}, {openTries, ""}} {
		write("session.jsonl", "v0\n")
		n := 0
		beforeOpen = func() {
			if n < tt.races {
				n++
				write("next.tmp", "v"+string(rune('0'+n))+"\n")
				if err := os.Rename(filepath.Join(dir, "next.tmp"), path); err != nil {
					t.Fatal(err)
				}
			}
		}
		f, err := OpenRead(root, "session.jsonl")
		beforeOpen = nil
		if tt.want == "" {
			if err == nil || !strings.Contains(err.Error(), "changed while opening") {
				t.Fatalf("%d races: %v, want changed while opening", tt.races, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%d races: %v", tt.races, err)
		}
		got, err := io.ReadAll(f)
		_ = f.Close()
		if err != nil || string(got) != tt.want {
			t.Fatalf("%d races: read %q (%v), want %q", tt.races, got, err, tt.want)
		}
	}
}
