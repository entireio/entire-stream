package localfs

import (
	"os"
	"path/filepath"
	"testing"
)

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
