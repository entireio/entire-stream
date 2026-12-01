//go:build unix

package agentrun

import (
	"fmt"
	"io"
	"os"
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

// Once the agent exits, what it left in its group (a background shell
// holding its output open) is stopped: the output ends.
func TestAgentExitStopsWhatItLeft(t *testing.T) {
	t.Parallel()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), "sh", "-c", "sleep 30 & exit 0")
	cmd.Stdout = w
	exited, err := StartAgent(cmd)
	if err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	<-exited //nolint:errcheck // exit 0
	read := make(chan error, 1)
	go func() { _, err := io.Copy(io.Discard, r); read <- err }()
	select {
	case err := <-read:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the agent's child still holds its output")
	}
}

// StopAgent asks the group to stop; KillAgent makes it.
func TestKillAgentKillsAGroupThatIgnoresSIGTERM(t *testing.T) {
	t.Parallel()
	cmd := exec.CommandContext(t.Context(), "sh", "-c", `trap 'echo term' TERM; echo ready; while :; do sleep 1; done`)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	exited, err := StartAgent(cmd)
	if err != nil {
		t.Fatal(err)
	}
	var ready string
	if _, err := fmt.Fscan(out, &ready); err != nil {
		t.Fatal(err)
	}
	if err := StopAgent(cmd.Process); err != nil {
		t.Fatal(err)
	}
	var got string // the shell says it took the SIGTERM, and goes on
	if _, err := fmt.Fscan(out, &got); err != nil || got != "term" {
		t.Fatalf("read %q, %v", got, err)
	}
	select {
	case err := <-exited:
		t.Fatalf("the agent exited on SIGTERM (%v)", err)
	default:
	}
	if err := KillAgent(cmd.Process); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-exited:
		if err == nil {
			t.Fatal("the agent exited 0 after SIGKILL")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("SIGKILL left the agent running")
	}
}
