//go:build unix

package stream

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// detachAttach starts `entire stream attach --detach <args> claude:<id>`
// (this test binary as the worker) and returns the worker's pid once id's
// history is on the server. Without a --host-pid in args, the worker's host
// is this test process, so a test cut short leaves no worker behind.
func detachAttach(t *testing.T, e *listEnv, id string, args ...string) int {
	t.Helper()
	streamtest.AppendTo(t, e.transcript(e.repo, id), streamtest.ClaudeLine(e.repo, id, 1))
	if !slices.Contains(args, hostPIDFlag) {
		args = append(args, hostPIDFlag, strconv.Itoa(os.Getpid()))
	}
	var out bytes.Buffer
	if err := agentrun.DetachAttach(t.Context(), agentrun.DetachAttachConfig{
		Bin:  os.Args[0],
		Args: append(append([]string{detachHelperRun, "--", attachCmd}, args...), "claude:"+id),
		Ref:  "claude:" + id,
		Out:  &out,
	}); err != nil {
		t.Fatalf("DetachAttach: %v", err)
	}
	m := regexp.MustCompile(`pid ([0-9]+)`).FindStringSubmatch(out.String())
	if m == nil {
		t.Fatalf("stdout = %q, want pid", out.String())
	}
	pid, _ := strconv.Atoi(m[1])                                 //nolint:errcheck // digits by the pattern
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) }) //nolint:errcheck // gone already, mostly
	streamtest.WaitFor(t, "history delivered", func() bool { return len(e.in.Events(id)) >= 1 })
	return pid
}

// reaped waits for the detached worker pid (this test's child) to exit and
// says whether it exited cleanly.
func reaped(t *testing.T, pid int) bool {
	t.Helper()
	var ws syscall.WaitStatus
	streamtest.WaitFor(t, "the worker gone", func() bool {
		wpid, err := syscall.Wait4(pid, &ws, syscall.WNOHANG, nil)
		return err == nil && wpid == pid
	})
	return ws.Exited() && ws.ExitStatus() == 0
}

// `entire stream stop` stops an attached session's stream and leaves it
// open, to resume (a plugin's /entire stream off).
func TestStopLeavesTheStreamOpen(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "cdcdcdcd-cdcd-4dcd-8dcd-cdcdcdcdcdcd"
	pid := detachAttach(t, e, id)
	var out bytes.Buffer
	if err := Run(t.Context(), []string{stopCmd, "claude:" + id}, strings.NewReader(""), &out, &out); err != nil {
		t.Fatalf("stop: %v (%s)", err, out.String())
	}
	if !reaped(t, pid) {
		t.Fatal("the worker didn't exit cleanly")
	}
	if stored := e.in.Stored(id); stored[len(stored)-1] == streamtest.KindClose {
		t.Fatalf("stored kinds = %v, want the stream left open", stored)
	}
	if !strings.Contains(out.String(), "open") {
		t.Fatalf("stop said %q, want the stream said to stay open", out.String())
	}
}

// `entire stream stop --close` closes the session's stream (a plugin's
// session end).
func TestStopCloseClosesTheSession(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "dededede-dede-4ede-8ede-dededededede"
	pid := detachAttach(t, e, id)
	var out bytes.Buffer
	if err := Run(t.Context(), []string{stopCmd, closeFlag, "claude:" + id}, strings.NewReader(""), &out, &out); err != nil {
		t.Fatalf("stop --close: %v (%s)", err, out.String())
	}
	if !reaped(t, pid) {
		t.Fatal("the worker didn't exit cleanly")
	}
	if stored := e.in.Stored(id); stored[len(stored)-1] != streamtest.KindClose {
		t.Fatalf("stored kinds = %v, want the session closed", stored)
	}
}

// stop refuses a session nothing streams, and one a launched run streams:
// signalling `entire stream claude` would stop the agent it runs.
func TestStopRefuses(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "efefefef-efef-4fef-8fef-efefefefefef"
	err := Run(t.Context(), []string{stopCmd, "claude:" + id}, strings.NewReader(""), io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "not being streamed") {
		t.Fatalf("err = %v, want not being streamed", err)
	}
	pid := streamtest.HoldSession(t, e.repo, id, "entire stream claude")
	err = Run(t.Context(), []string{stopCmd, closeFlag, "claude:" + id}, strings.NewReader(""), io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "entire stream claude") || !strings.Contains(err.Error(), strconv.Itoa(pid)) {
		t.Fatalf("err = %v, want the launched run named and left alone", err)
	}
	if syscall.Kill(pid, 0) != nil {
		t.Fatal("the launched run's process was signalled")
	}
}

func TestHoldSessionHelper(t *testing.T) { streamtest.HoldHelper(t) }

// A close the server doesn't acknowledge leaves the stream open: stop
// --close says so and fails, rather than report it closed.
func TestStopCloseReportsAStreamLeftOpen(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "a1a1a1a1-a1a1-4a1a-8a1a-a1a1a1a1a1a1"
	pid := detachAttach(t, e, id)
	e.in.DelayClose(10 * time.Second) // past attach's final flush
	var out bytes.Buffer
	err := Run(t.Context(), []string{stopCmd, closeFlag, "claude:" + id}, strings.NewReader(""), &out, &out)
	if err == nil || !strings.Contains(err.Error(), "open") {
		t.Fatalf("stop --close: err = %v (%s), want the stream said to be left open", err, out.String())
	}
	reaped(t, pid)
}

// A second stop --close while the first one's close runs (or after a
// Ctrl-C, or the host's exit) never turns the close into "left open".
func TestStopCloseTwiceStillCloses(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "b2b2b2b2-b2b2-4b2b-8b2b-b2b2b2b2b2b2"
	pid := detachAttach(t, e, id)
	e.in.DelayClose(3 * time.Second) // a close in flight past the Ctrl-C grace
	errs := make(chan error, 2)
	for range 2 {
		go func() {
			errs <- Run(t.Context(), []string{stopCmd, closeFlag, "claude:" + id}, strings.NewReader(""), io.Discard, io.Discard)
		}()
		time.Sleep(agentrun.InterruptGrace + 500*time.Millisecond)
	}
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatalf("stop --close: %v", err)
		}
	}
	reaped(t, pid)
	if stored := e.in.Stored(id); stored[len(stored)-1] != streamtest.KindClose {
		t.Fatalf("stored kinds = %v, want the session closed", stored)
	}
}

// stop names the agent: another agent's prefix on this session's ID is
// refused, and its attach goes on.
func TestStopRefusesAnotherAgentsSession(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "c3c3c3c3-c3c3-4c3c-8c3c-c3c3c3c3c3c3"
	pid := detachAttach(t, e, id)
	err := Run(t.Context(), []string{stopCmd, "codex:" + id}, strings.NewReader(""), io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "claude:"+id) {
		t.Fatalf("err = %v, want the session's own reference named", err)
	}
	if syscall.Kill(pid, 0) != nil {
		t.Fatal("the attach was stopped")
	}
}

// A record a crashed attach left can show for an instant while a new
// holder takes the lock, before it writes its own: stop signals only a
// holder whose record holds still, never the stale record's pid (perhaps
// reused by an unrelated process since).
func TestStopIgnoresARecordAStaleHolderLeft(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "d4d4d4d4-d4d4-4d4d-8d4d-d4d4d4d4d4d4"
	holder := streamtest.HoldSession(t, e.repo, id, agentrun.AttachHolder)
	bystander := exec.CommandContext(t.Context(), "sleep", "60")
	if err := bystander.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bystander.Process.Kill(); _ = bystander.Wait() }) //nolint:errcheck // cleanup
	lock := filepath.Join(e.repo, ".entire", "tmp", "streams", id+".lock")
	record, err := os.ReadFile(lock)
	if err != nil {
		t.Fatal(err)
	}
	stale := fmt.Sprintf(`{"pid":%d,"holder":%q,"since":"2026-01-01T00:00:00Z"}`+"\n", bystander.Process.Pid, agentrun.AttachHolder)
	if err := os.WriteFile(lock, []byte(stale), 0o600); err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(30*time.Millisecond, func() { _ = os.WriteFile(lock, record, 0o600) })                  //nolint:errcheck // the test fails below if not
	_ = Run(t.Context(), []string{stopCmd, "claude:" + id}, strings.NewReader(""), io.Discard, io.Discard) //nolint:errcheck // the holder isn't a real attach
	// Exited (signalled), it would wait to be reaped: wait4 tells, kill(0) can't.
	var ws syscall.WaitStatus
	if wpid, _ := syscall.Wait4(bystander.Process.Pid, &ws, syscall.WNOHANG, nil); wpid == bystander.Process.Pid { //nolint:errcheck // checked by the pid
		t.Fatalf("stop signalled the stale record's pid (%v)", ws)
	}
	streamtest.WaitFor(t, "the holder signalled", func() bool {
		wpid, _ := syscall.Wait4(holder, &ws, syscall.WNOHANG, nil) //nolint:errcheck // checked by the pid
		return wpid == holder
	})
}
