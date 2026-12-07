package console

import (
	"os/exec"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const goosWindows = "windows"

// set only says what the loop wants; the worker starts the inhibitor for a
// turn and stops it after, and close stops it for good.
func TestKeepAwakeFollowsTheTurns(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == goosWindows {
		t.Skip("no inhibitor on Windows yet (follow-up 121)")
	}
	a := newKeepAwake("Claude", func(string) {})
	a.command = func(string) *exec.Cmd { return exec.Command("sleep", "60") } //nolint:noctx // stopped by the test
	wait := func(running bool) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); a.running() != running; time.Sleep(10 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("running = %v, want %v", !running, running)
			}
		}
	}
	a.set(true)
	wait(true)
	a.set(false)
	wait(false)
	a.set(true)
	wait(true)
	a.close()
	if a.running() {
		t.Fatal("running after close")
	}
}

// An inhibitor that ends by itself (no logind or polkit, say) is logged
// once with what it said, never retried every turn, and never "killed"
// afterwards: its pid may be another process's by then.
func TestKeepAwakeGivesUpOnAnInhibitorThatExits(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == goosWindows {
		t.Skip("no inhibitor on Windows yet (follow-up 121)")
	}
	logged := make(chan string, 4)
	a := newKeepAwake("Claude", func(s string) { logged <- s })
	var starts atomic.Int32
	a.command = func(string) *exec.Cmd {
		starts.Add(1)
		return exec.Command("sh", "-c", "echo no logind here >&2; exit 3") //nolint:noctx // ends at once
	}
	a.set(true)
	var line string
	select {
	case line = <-logged:
	case <-time.After(5 * time.Second):
		t.Fatal("an inhibitor that exited by itself was never logged")
	}
	if !strings.Contains(line, "no logind here") {
		t.Fatalf("logged %q, want the inhibitor's own words", line)
	}
	a.set(false)
	a.set(true)
	a.close() // the worker has handled both by now
	if n := starts.Load(); n != 1 {
		t.Fatalf("the inhibitor was started %d times, want once", n)
	}
	if len(logged) != 0 {
		t.Fatalf("logged again: %q", <-logged)
	}
	if a.running() {
		t.Fatal("running after the inhibitor ended")
	}
}

// An inhibitor that dies while a child of it lives on holding its stderr
// (systemd-inhibit killed from outside, its cat running) doesn't hold the
// worker until the child ends.
func TestKeepAwakeDoesNotWaitForAnInhibitorsChild(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == goosWindows {
		t.Skip("no inhibitor on Windows yet (follow-up 121)")
	}
	logged := make(chan string, 4)
	a := newKeepAwake("Claude", func(s string) { logged <- s })
	a.command = func(string) *exec.Cmd {
		return exec.Command("sh", "-c", "sleep 8 & exit 0") //nolint:noctx // the child ends after 8 s
	}
	a.set(true)
	select {
	case <-logged:
	case <-time.After(5 * time.Second):
		t.Fatal("the worker waited for the inhibitor's child")
	}
	a.close()
}
