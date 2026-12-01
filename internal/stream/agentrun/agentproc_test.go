//go:build unix

package agentrun

import (
	"fmt"
	"os/exec"
	"syscall"
	"testing"
	"time"
)

// StartAgent puts the agent in a group of its own; StopAgent stops the
// whole group, a child the agent started included.
func TestStopAgentStopsTheGroup(t *testing.T) {
	t.Parallel()
	cmd := exec.CommandContext(t.Context(), "sh", "-c", "sleep 30 & echo $!; wait")
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	exited, err := StartAgent(cmd)
	if err != nil {
		t.Fatal(err)
	}
	var child int
	if _, err := fmt.Fscan(out, &child); err != nil {
		t.Fatal(err)
	}
	if pgid, err := syscall.Getpgid(cmd.Process.Pid); err != nil || pgid != cmd.Process.Pid {
		t.Fatalf("pgid %d (%v), want the agent's own group %d", pgid, err, cmd.Process.Pid)
	}
	if err := StopAgent(cmd.Process); err != nil {
		t.Fatal(err)
	}
	if err := <-exited; err == nil {
		t.Fatal("the agent exited 0 after SIGTERM")
	}
	deadline := time.Now().Add(5 * time.Second)
	for processRunning(child) {
		if time.Now().After(deadline) {
			t.Fatalf("the agent's child %d still runs", child)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
