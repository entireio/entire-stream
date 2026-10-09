package streamobserver

import (
	"os"
	"path/filepath"
	"testing"
)

func newTestStore(t *testing.T) *sessionStore {
	t.Helper()
	store, err := claudeStore(t.TempDir(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(store.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	return store
}

func TestStorePathSafety(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	for _, id := range []string{"../escape", "a/b", "a\\b", "", "NUL", "COM1", "/etc/passwd", "s\x1b"} {
		if _, _, err := s.SessionFile(id); err == nil {
			t.Errorf("accepted %q", id)
		}
	}
	name, path, err := s.SessionFile("session-1")
	if err != nil || path != filepath.Join(s.dir, name) {
		t.Fatalf("%s %s %v", name, path, err)
	}
	writeTest(t, path, "hello")
	f, err := s.OpenRead(name)
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	if err := os.Rename(s.dir, s.dir+"-real"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(s.dir+"-real", s.dir); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if f, err := s.OpenRead(name); err == nil {
		f.Close()
		t.Fatal("followed project symlink")
	}
}
