//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd || windows

package livestream

import (
	"encoding/json"
	"os"
	"testing"
	"time"
)

// HeldBy names a session's holder only while it holds the lock: a record
// left by a holder that crashed (its pid perhaps reused since) names no one.
func TestHeldBy(t *testing.T) {
	dir, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	const id = "s1"
	if _, held := HeldBy(dir, id); held {
		t.Fatal("held with no lock file")
	}
	f, err := lockFile(dir, stateFileName(id)+".lock")
	if err != nil {
		t.Fatal(err)
	}
	want := Holder{PID: 4242, Command: "entire stream attach", Since: time.Now().UTC().Truncate(time.Second)}
	b, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	writeHolder(f, b)
	h, held := HeldBy(dir, id)
	if !held || h.PID != want.PID || h.Command != want.Command {
		t.Fatalf("HeldBy = %+v, %v; want %+v while locked", h, held, want)
	}
	_ = f.Close() // released; the record stays
	if h, held := HeldBy(dir, id); held {
		t.Fatalf("HeldBy = %+v after the release, want none", h)
	}
	// The probe let the lock go: a client can claim it.
	g, err := lockFile(dir, stateFileName(id)+".lock")
	if err != nil {
		t.Fatalf("claim after HeldBy: %v", err)
	}
	_ = g.Close()
}
