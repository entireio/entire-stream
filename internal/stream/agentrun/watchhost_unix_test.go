//go:build unix

package agentrun

import (
	"os/exec"
	"testing"
	"time"
)

// watchHost says when the host process is gone, and not before.
func TestWatchHost(t *testing.T) {
	host := exec.CommandContext(t.Context(), "sleep", "30")
	if err := host.Start(); err != nil {
		t.Fatal(err)
	}
	reaped := make(chan struct{})
	go func() { _ = host.Wait(); close(reaped) }() //nolint:errcheck // killed below
	gone := watchHost(t.Context(), host.Process.Pid, 20*time.Millisecond)
	select {
	case <-gone:
		t.Fatal("gone while the host runs")
	case <-time.After(200 * time.Millisecond):
	}
	_ = host.Process.Kill() //nolint:errcheck // checked by the wait below
	<-reaped
	select {
	case <-gone:
	case <-time.After(5 * time.Second):
		t.Fatal("not gone after the host exited")
	}
}
