package streamobserver

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
)

const testTranscriptName = "s.jsonl"

func TestWatchMissingDirectoriesAndRecreation(t *testing.T) {
	t.Parallel()
	home := filepath.Join(t.TempDir(), "new-home", "claude")
	store, err := claudeStore(home, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	watch, err := newDirectoryWatch(store)
	if err != nil {
		t.Fatal(err)
	}
	defer watch.watcher.Close()
	if watch.root.location.atStore {
		t.Fatal("watch claims missing store exists")
	}
	if _, err := os.Stat(home); !os.IsNotExist(err) {
		t.Fatal("watcher created Claude's home")
	}
	if err := os.MkdirAll(store.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	awaitWatch(t, watch, func() bool { return watch.root.location.atStore })
	if err := os.Remove(store.dir); err != nil {
		t.Fatal(err)
	}
	awaitWatch(t, watch, func() bool { return !watch.root.location.atStore })
	if err := os.Mkdir(store.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	awaitWatch(t, watch, func() bool { return watch.root.location.atStore })
	// A recreated directory must be genuinely watched, not just statted once.
	writeTest(t, filepath.Join(store.dir, testTranscriptName), "one\n")
	awaitFileEvent(t, watch, testTranscriptName)
}

func awaitWatch(t *testing.T, w *directoryWatch, done func() bool) {
	t.Helper()
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for !done() {
		select {
		case e, ok := <-w.watcher.Events:
			if !ok {
				t.Fatal("watch events closed")
			}
			if _, err := w.changed(e); err != nil {
				t.Fatal(err)
			}
		case err := <-w.watcher.Errors:
			t.Fatal(err)
		case <-timeout.C:
			t.Fatalf("watch did not advance; path=%s atStore=%v", w.root.location.path, w.root.location.atStore)
		}
	}
}

func awaitFileEvent(t *testing.T, w *directoryWatch, want string) {
	t.Helper()
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for {
		select {
		case e, ok := <-w.watcher.Events:
			if !ok {
				t.Fatal("watch events closed")
			}
			changes, err := w.changed(e)
			if err != nil {
				t.Fatal(err)
			}
			for _, change := range changes {
				if change.name == want || change.name == "" {
					return
				}
			}
		case err := <-w.watcher.Errors:
			t.Fatal(err)
		case <-timeout.C:
			t.Fatal("no native file notification")
		}
	}
}

func TestWatchSymlinkPolicy(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	link := filepath.Join(t.TempDir(), "claude")
	if err := os.Symlink(s.home, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	alias, err := claudeStore(link, s.repo)
	if err != nil {
		t.Fatal(err)
	}
	watch, err := newDirectoryWatch(alias)
	if err != nil {
		t.Fatal(err)
	}
	defer watch.watcher.Close()
	writeTest(t, filepath.Join(s.dir, testTranscriptName), "hello\n")
	awaitFileEvent(t, watch, testTranscriptName)
	// The configured home can be a link, but a project inside it cannot.
	if err := os.Rename(s.dir, s.dir+"-real"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(s.dir+"-real", s.dir); err != nil {
		t.Fatal(err)
	}
	if _, err := watch.refresh(); err == nil {
		t.Fatal("followed project-directory link")
	}
}

func TestOverflowRescansOnlyKnownActiveSessions(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	watch, err := newDirectoryWatch(s)
	if err != nil {
		t.Fatal(err)
	}
	defer watch.watcher.Close()
	active := &watched{name: testTranscriptName, offset: 1234}
	ended := &watched{name: "old.jsonl", ended: true}
	sessions := map[string]*watched{"s": active, "old": ended}
	reported := 0
	report := func(string) { reported++ }
	if err := watch.recover(fsnotify.ErrEventOverflow, sessions, report); err != nil {
		t.Fatal(err)
	}
	if active.nextRead.IsZero() || !ended.nextRead.IsZero() || active.offset != 1234 || reported != 1 {
		t.Fatal("bad overflow reconciliation")
	}
	failure := errors.New("watch failed")
	if err := watch.recover(failure, sessions, report); !errors.Is(err, failure) {
		t.Fatalf("watch failure hidden: %v", err)
	}
	if reported != 1 {
		t.Fatal("non-overflow error treated as recoverable")
	}
	// Ignore a file from outside the watched directory. Watch notifications
	// cannot register a session or authorize reading an arbitrary path.
	changes, err := watch.changed(fsnotify.Event{Name: filepath.Join(t.TempDir(), testTranscriptName), Op: fsnotify.Write})
	if err != nil || len(changes) != 0 {
		t.Fatalf("foreign event: %v %v", changes, err)
	}
}
