//go:build unix

package claude

import (
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"
)

// A FIFO at a settings path is skipped, not opened: the open would block
// until a writer came, holding up the start of the stream.
func TestHooksOffSkipsAFIFO(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := syscall.Mkfifo(filepath.Join(dir, "managed-settings.json"), 0o600); err != nil {
		t.Skip("no FIFO here:", err)
	}
	done := make(chan string, 1)
	go func() { done <- hooksOff(dir, filepath.Join(dir, "missing.json")) }()
	select {
	case got := <-done:
		if got != "" {
			t.Fatalf("hooksOff = %q", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("hooksOff blocked on the FIFO")
	}
}

// An owner's --settings that is a FIFO is refused without blocking the
// launch.
func TestHeadsUpRefusesAFIFOSettings(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := syscall.Mkfifo(filepath.Join(dir, "fifo"), 0o600); err != nil {
		t.Fatal(err)
	}
	args := []string{SettingsOption, "fifo"}
	if got, err := withHooks(args, dir, filepath.Join(t.TempDir(), "m.json")); err == nil || !slices.Equal(got, args) {
		t.Fatalf("%q, %v", got, err)
	}
}
