//go:build unix

package stream

import (
	"bytes"
	"io"
	"os"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// detachAttach starts `entire stream attach --detach claude:<id>` (this test
// binary as the worker) and returns the worker's pid once id's history is
// on the server.
func detachAttach(t *testing.T, e *listEnv, id string) int {
	t.Helper()
	streamtest.AppendTo(t, e.transcript(e.repo, id), streamtest.ClaudeLine(e.repo, id, 1))
	var out bytes.Buffer
	if err := agentrun.DetachAttach(t.Context(), agentrun.DetachAttachConfig{
		Bin:  os.Args[0],
		Args: []string{detachHelperRun, "--", attachCmd, "claude:" + id},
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

// detachHelperRun runs TestAttachDetachHelper as the detached worker.
const detachHelperRun = "-test.run=^TestAttachDetachHelper$"

func TestHoldSessionHelper(t *testing.T) { streamtest.HoldHelper(t) }
