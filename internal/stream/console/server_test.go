package console

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

// shortRunDir points the per-user folder at a new short folder.
func shortRunDir(t *testing.T) string {
	t.Helper()
	base := "/tmp" // a socket's path must stay short
	if runtime.GOOS == "windows" {
		base = "" // the temp folder, in its short (8.3) form
	}
	dir, err := os.MkdirTemp(base, "es") //nolint:usetesting // as above
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	for _, name := range []string{"TMPDIR", "TMP", "TEMP", "XDG_RUNTIME_DIR"} {
		t.Setenv(name, dir)
	}
	return dir
}

// The socket is this user's only, and a second host of the session can't
// listen while the first does.
func TestListenOneHostPerSession(t *testing.T) {
	shortRunDir(t)
	ln, socket, release, err := listen(t.Context(), testSession)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	defer ln.Close()
	checkSocketPrivate(t, socket)
	if filepath.Dir(socket) == "" {
		t.Fatal("no folder")
	}
	if _, _, _, err := listen(t.Context(), testSession); !errors.Is(err, errSocketHeld) {
		t.Fatalf("a second listen: %v, want errSocketHeld", err)
	}
}

// A host that doesn't answer may be one that just ended and still holds its
// lock while its last calls go out: listenWhenFree waits for it, says so
// once, and takes the socket when the lock frees; a lock that stays held is
// still errSocketHeld.
func TestListenWhenFreeWaitsForTheEndingHost(t *testing.T) {
	shortRunDir(t)
	ln, _, release, err := listen(t.Context(), testSession)
	if err != nil {
		t.Fatal(err)
	}
	waits := 0
	got, _, free, err := listenWhenFree(t.Context(), testSession, 10*time.Second, time.Millisecond, func() {
		waits++
		_ = ln.Close() // the previous host finishes: its drain done
		release()
	})
	if err != nil {
		t.Fatalf("the lock was freed: %v", err)
	}
	defer free()
	defer got.Close()
	if waits != 1 {
		t.Fatalf("said %d times that it waits, want once", waits)
	}

	_, _, _, err = listenWhenFree(t.Context(), testSession, 20*time.Millisecond, time.Millisecond, func() {})
	if !errors.Is(err, errSocketHeld) {
		t.Fatalf("a lock that stays held: %v, want errSocketHeld", err)
	}
}
