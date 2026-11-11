//go:build !windows

package droid

import (
	"os"
	"path/filepath"
	"testing"
)

// On Windows a file's mode doesn't make it unreadable.

// A new file that can't be read for a moment (here: its mode, as with a
// file vanished or open-file limits) is looked at again on the folder's
// next write, not set aside for good.
func TestFollowRetriesANewFileItCouldNotRead(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	s, err := Expect(e.cfg, e.repo)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(s.store.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	f := follow(t, e.cfg, s)
	file := filepath.Join(s.store.dir, "retried.jsonl")
	if err := os.WriteFile(file, []byte(headerLine("retried", e.repo, "")+"\n"), 0o000); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the read failure", func() bool { return e.reports.count("Cannot read new Droid session file "+file) == 1 })
	if err := os.Chmod(file, 0o600); err != nil {
		t.Fatal(err)
	}
	appendLines(t, file, userLine("m1", "hi"))
	// kqueue can't watch a file it couldn't open, so the write is seen
	// through the folder: Droid writes <id>.settings.json beside it.
	if err := os.WriteFile(filepath.Join(s.store.dir, "retried.settings.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if tr, _ := f.started(); tr.SessionID != "retried" {
		t.Fatalf("started %s, want retried; reports:\n%s", tr.SessionID, e.reports)
	}
}
