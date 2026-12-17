//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd || windows

package livestream

import (
	"encoding/json"
	"errors"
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

// A claim that meets the lock held with no holder record (a HeldBy probe,
// or another claim at the instant before it writes its record) waits for
// it rather than refuse the session; one a holder keeps, with its record,
// is refused at once.
func TestClaimWaitsOutAProbe(t *testing.T) {
	dir := t.TempDir()
	st, err := openState(dir, "entire stream attach")
	if err != nil {
		t.Fatal(err)
	}
	defer st.close(func(string, ...any) {})
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	const id = "s1"
	probe, err := lockFile(root, stateFileName(id)+".lock")
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(50*time.Millisecond, func() { _ = probe.Close() })
	if err := st.claim(id, func(string, ...any) {}); err != nil {
		t.Fatalf("claim behind a probe: %v", err)
	}

	other, err := openState(dir, "entire stream claude")
	if err != nil {
		t.Fatal(err)
	}
	defer other.close(func(string, ...any) {})
	start := time.Now()
	var locked *LockedError
	if err := other.claim(id, func(string, ...any) {}); !errors.As(err, &locked) || locked.Holder.Command != "entire stream attach" {
		t.Fatalf("claim of a held session: %v, want it refused naming its holder", err)
	}
	if took := time.Since(start); took > 100*time.Millisecond {
		t.Fatalf("refused after %v, want at once", took)
	}
}
