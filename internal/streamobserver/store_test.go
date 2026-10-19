package streamobserver

import (
	"errors"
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

// A store whose sessions sit directly in its home (Pi's flat session
// directory) opens and watches the home itself.
func TestStoreWithoutFolders(t *testing.T) {
	t.Parallel()
	home := t.TempDir()
	s := newStore(home, t.TempDir(), "Pi")
	writeTest(t, filepath.Join(home, "x_s1.jsonl"), "hello")
	f, err := s.OpenRead("x_s1.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	path, _, atStore, err := s.watchDirectory()
	if err != nil || !atStore {
		t.Fatalf("watch %q at store %v: %v", path, atStore, err)
	}
}

func TestPiProject(t *testing.T) {
	t.Parallel()
	for repo, want := range map[string]string{
		"/Users/me/dev/app": "--Users-me-dev-app--",
		"/private/tmp":      "--private-tmp--",
		`C:\work\app`:       "--C--work-app--",
	} {
		if got := piProject(repo); got != want {
			t.Errorf("%s: %s", repo, got)
		}
	}
}

func TestPiFileCheck(t *testing.T) {
	t.Parallel()
	home, repo := t.TempDir(), t.TempDir()
	s, err := piStore(home, "", repo)
	if err != nil {
		t.Fatal(err)
	}
	id := "0199a000-0000-7000-8000-000000000001"
	good := filepath.Join(s.dir, "2026-10-16T10-00-00-000Z_"+id+".jsonl")
	if name, err := s.piFile(id, good); err != nil || name != filepath.Base(good) {
		t.Fatalf("%s %v", name, err)
	}
	for _, bad := range []string{
		filepath.Join(home, "sessions", "--other--", "x_"+id+".jsonl"), // another checkout
		filepath.Join(s.dir, "x_other.jsonl"),                          // another session
		filepath.Join(s.dir, "..", "x_"+id+".jsonl"),                   // outside
	} {
		if _, err := s.piFile(id, bad); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
	if _, err := s.piFile("a b", filepath.Join(s.dir, "x_a b.jsonl")); err == nil {
		t.Error("accepted an id that fails the pattern")
	}
	if _, err := s.piFile("../x", good); err == nil {
		t.Error("accepted a bad id")
	}
}

// In a flat session directory the file's header names its checkout.
func TestPiFlatHeader(t *testing.T) {
	t.Parallel()
	dir, repo := t.TempDir(), t.TempDir()
	s, err := piStore(t.TempDir(), dir, repo)
	if err != nil || !s.flat || s.dir != dir {
		t.Fatalf("%+v %v", s, err)
	}
	writeTest(t, filepath.Join(dir, "x_s1.jsonl"), `{"type":"session","version":3,"id":"s1","cwd":"`+repo+`"}`+"\n")
	if cwd, err := s.headerCwd("x_s1.jsonl"); err != nil || cwd != repo {
		t.Fatalf("%q %v", cwd, err)
	}
	if _, err := s.headerCwd("missing.jsonl"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing file: %v", err)
	}
}
