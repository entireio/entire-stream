//go:build unix

package agentcontract

import (
	"bytes"
	"context"
	"errors"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Run runs an agent once in c.Cwd and waits for it to exit. The agent's
// exit status is ignored: an agent run with no login or a dummy key fails
// after writing the session, one with a real key (Cursor, Droid)
// succeeds. Its output is logged.
//
// The agent runs in its own process group, which the run timeout kills
// whole, and which is killed once the agent exits: a helper it started
// (a node worker, an MCP server) neither outlives the test nor, holding
// the output pipe, keeps Run waiting.
func Run(t *testing.T, c Checkout, env []string, command string, args ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), runTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, command, args...)
	cmd.Dir, cmd.Env = c.Cwd, withPWD(env, c.Cwd)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 5 * time.Second
	out, err := cmd.CombinedOutput()
	if cmd.Process != nil {
		// What the agent left running, if anything.
		if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil && !exited(err) {
			t.Errorf("stop %s's group %d: %v", command, cmd.Process.Pid, err)
		}
	}
	t.Logf("%s %s (in %s): %v\n%s", command, strings.Join(args, " "), c.Cwd, err, tail(out))
	if ctx.Err() != nil {
		t.Fatalf("%s did not exit within %v", command, runTimeout)
	}
}

// RunTTY runs an interactive agent in a pseudo-terminal (script(1)) in
// c.Cwd until done reports true, then stops it. It fails the test when done
// isn't true within the run timeout.
//
// script starts the agent in a new session, so the agent is in its own
// process group, not script's: RunTTY finds it (script's child), stops that
// group (SIGTERM, then SIGKILL) and waits until it is gone before
// returning, so nothing writes into the test's temporary folders during
// their cleanup. A process the agent moves to yet another group is not
// tracked.
func RunTTY(t *testing.T, c Checkout, env []string, done func() bool, command string, args ...string) {
	t.Helper()
	var cmd *exec.Cmd
	if runtime.GOOS == "darwin" {
		cmd = exec.CommandContext(t.Context(), "script", append([]string{"-q", "/dev/null", command}, args...)...)
	} else { // util-linux
		cmd = exec.CommandContext(t.Context(), "script", "-qfec", shellQuote(append([]string{command}, args...)), "/dev/null")
	}
	cmd.Dir, cmd.Env = c.Cwd, withPWD(env, c.Cwd)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// Only when the test itself ends: the run timeout below stops the agent
	// first, as script's death would leave it running.
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 5 * time.Second // the terminal's output copy, if something still holds it
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", command, err)
	}
	agent := 0 // the agent's process (and group) ID, once seen
	deadline := time.Now().Add(runTimeout)
	ok := false
	for time.Now().Before(deadline) {
		if agent == 0 {
			agent = child(t, cmd.Process.Pid)
		}
		if ok = done(); ok {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if ok {
		time.Sleep(time.Second) // let it finish the write done saw begin
	}
	if agent == 0 { // done, or the deadline, came before a poll saw it
		agent = child(t, cmd.Process.Pid)
	}
	if agent != 0 {
		stopGroup(t, agent, command)
	}
	// script is this test's child: once killed it stays a zombie, which on
	// Linux still counts in its group, until Wait reaps it. So kill, then
	// Wait, rather than polling the group as for the agent.
	if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil && !exited(err) {
		t.Errorf("stop script (group %d): %v", cmd.Process.Pid, err)
	}
	waitErr := cmd.Wait() // stopped: an error is expected
	t.Logf("%s %s (in %s, terminal, process group %d): %v\n%s", command, strings.Join(args, " "), c.Cwd, agent, waitErr, tail(out.Bytes()))
	if !ok {
		t.Fatalf("%s did not write its session within %v", command, runTimeout)
	}
}

// child is the process ID of pid's child (pgrep -P), or 0 while it has none.
func child(t *testing.T, pid int) int {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), "pgrep", "-P", strconv.Itoa(pid)).Output()
	if err != nil { // exit status 1: no child yet
		return 0
	}
	n, err := strconv.Atoi(firstLine(strings.TrimSpace(string(out))))
	if err != nil {
		return 0
	}
	return n
}

// exited reports whether a signal to a process group failed because the
// group is gone: ESRCH, or EPERM, which macOS returns when only an exited,
// not yet reaped process is left in it (every process here is this user's,
// so EPERM never means another user's group).
func exited(err error) bool {
	return errors.Is(err, syscall.ESRCH) || errors.Is(err, syscall.EPERM)
}

// stopGroup stops process group pgid: SIGTERM, then SIGKILL if it is still
// there after a few seconds. It fails the test if the group outlives that.
func stopGroup(t *testing.T, pgid int, what string) {
	t.Helper()
	gone := func(wait time.Duration) bool {
		for end := time.Now().Add(wait); ; time.Sleep(100 * time.Millisecond) {
			if exited(syscall.Kill(-pgid, 0)) {
				return true
			}
			if time.Now().After(end) {
				return false
			}
		}
	}
	for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGKILL} {
		if err := syscall.Kill(-pgid, sig); exited(err) {
			return
		} else if err != nil {
			t.Errorf("stop %s (group %d): %v", what, pgid, err)
			return
		}
		if gone(3 * time.Second) {
			return
		}
	}
	t.Errorf("%s (group %d) is still running after SIGKILL", what, pgid)
}

func shellQuote(args []string) string {
	q := make([]string, len(args))
	for i, a := range args {
		q[i] = "'" + strings.ReplaceAll(a, "'", `'\''`) + "'"
	}
	return strings.Join(q, " ")
}
