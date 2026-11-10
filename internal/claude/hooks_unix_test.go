//go:build unix

package claude

import (
	"path/filepath"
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
