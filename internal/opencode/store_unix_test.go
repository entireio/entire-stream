//go:build unix

package opencode

import (
	"syscall"
	"testing"
	"time"
)

// A log replaced by a FIFO is refused at once: opening it for appending
// does not wait for a reader, which would hang the follow loop.
func TestLogRefusesAFIFO(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	if err := createLog(repo, place{id: "ses_other"}); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(logPath(Config{Repo: repo}, testID), 0o600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- createLog(repo, place{id: testID}) }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a FIFO was opened as the log")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("opening a FIFO as the log hangs")
	}
}
