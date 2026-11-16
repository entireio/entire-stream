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

func openRoot(t *testing.T) (*os.Root, string) {
	t.Helper()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	return root, dir
}

// OpenAppend creates and appends (the Codex log's tests), and refuses
// links, folders and names that aren't one file of root.
func TestOpenAppendRefusesLinksAndDirectories(t *testing.T) {
	t.Parallel()
	root, dir := openRoot(t)
	target := filepath.Join(dir, "target")
	if err := os.WriteFile(target, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "missing"), filepath.Join(dir, "dangling")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "sub"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"link", "dangling", "sub", "", "..", "a/b"} {
		if f, err := OpenAppend(root, name); err == nil {
			_ = f.Close()
			t.Errorf("OpenAppend(%q) succeeded", name)
		}
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != "keep" {
		t.Fatalf("link target changed: %q, %v", data, err)
	}
	if _, err := os.Lstat(filepath.Join(dir, "missing")); !os.IsNotExist(err) {
		t.Fatal("a dangling link's target was created")
	}
}

// Truncate cuts a file appended through OpenAppend's handle, which then
// appends at the new end, and refuses links and folders.
func TestTruncateBesideAnAppendHandle(t *testing.T) {
	t.Parallel()
	root, dir := openRoot(t)
	f, err := OpenAppend(root, "log")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString("kept|torn"); err != nil {
		t.Fatal(err)
	}
	if err := Truncate(root, "log", 5); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("next"); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "log")); err != nil || string(data) != "kept|next" {
		t.Fatalf("log = %q, %v; want kept|next", data, err)
	}
	if err := os.Mkdir(filepath.Join(dir, "sub"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "log"), filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"link", "sub", "missing", "..", "a/b"} {
		if err := Truncate(root, name, 0); err == nil {
			t.Errorf("Truncate(%q) succeeded", name)
		}
	}
	if data, err := os.ReadFile(filepath.Join(dir, "log")); err != nil || string(data) != "kept|next" {
		t.Fatalf("a refused Truncate changed the log: %q, %v", data, err)
	}
}
