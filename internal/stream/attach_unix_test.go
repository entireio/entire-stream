//go:build unix

package stream

import (
	"bytes"
	"os"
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

// TestAttachDetachHelper is re-executed by TestAttachDetachAndSIGTERM with
// ENTIRE_STREAM_ATTACH_DETACHED=1 so DetachAttach runs the real Run() path.
func TestAttachDetachHelper(t *testing.T) {
	if !agentrun.IsDetached() {
		return
	}
	i := slices.Index(os.Args, "--")
	if i < 0 || i+1 >= len(os.Args) {
		t.Fatal("missing -- args")
	}
	_ = Run(t.Context(), os.Args[i+1:], strings.NewReader(""), os.Stdout, os.Stderr) //nolint:errcheck // helper reports errors on stdout for DetachAttach
}

func TestAttachDetachAndSIGTERM(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "ffffffff-ffff-4fff-8fff-ffffffffffff"
	transcript := e.transcript(e.repo, id)
	streamtest.AppendTo(t, transcript, streamtest.ClaudeLine(e.repo, id, 1))

	helperArgs := func(ref string) []string {
		return []string{"-test.run=^TestAttachDetachHelper$", "--", attachCmd, ref}
	}

	// Missing session reports its error through the startup pipe.
	if err := agentrun.DetachAttach(t.Context(), agentrun.DetachAttachConfig{
		Bin:  os.Args[0],
		Args: helperArgs("claude:00000000-0000-4000-8000-000000000000"),
		Out:  &bytes.Buffer{},
	}); err == nil || !strings.Contains(err.Error(), "the Claude session to attach") {
		t.Fatalf("missing session detach: err = %v", err)
	}

	// Valid session detaches, prints link + PID, and streams history + live turn.
	var out bytes.Buffer
	if err := agentrun.DetachAttach(t.Context(), agentrun.DetachAttachConfig{
		Bin:  os.Args[0],
		Args: helperArgs("claude:" + id),
		Out:  &out,
	}); err != nil {
		t.Fatalf("DetachAttach: %v", err)
	}
	pidMatch := regexp.MustCompile(`pid ([0-9]+)`).FindStringSubmatch(out.String())
	if pidMatch == nil {
		t.Fatalf("stdout = %q, want pid", out.String())
	}
	pid, err := strconv.Atoi(pidMatch[1])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGTERM) }) //nolint:errcheck // worker may already have exited
	if !strings.Contains(out.String(), "entire stream: live: session "+id) || !strings.Contains(out.String(), "(Claude)") {
		t.Fatalf("stdout = %q, want live link", out.String())
	}
	if !strings.Contains(out.String(), "entire stream: streaming in the background") {
		t.Fatalf("stdout = %q, want streaming once the server acked", out.String())
	}

	streamtest.WaitFor(t, "detached history delivered", func() bool {
		return len(e.in.Events(id)) >= 1
	})
	historyCount := len(e.in.Events(id))

	// A second detached attach on the same session is refused by the stream lock.
	if err := agentrun.DetachAttach(t.Context(), agentrun.DetachAttachConfig{
		Bin:  os.Args[0],
		Args: helperArgs("claude:" + id),
		Out:  &bytes.Buffer{},
	}); err == nil || !strings.Contains(err.Error(), "already being streamed") {
		t.Fatalf("second DetachAttach: err = %v, want already-streamed refusal", err)
	}

	// Live turn appended while detached is delivered.
	streamtest.AppendTo(t, transcript, streamtest.ClaudeLine(e.repo, id, 2))
	streamtest.WaitFor(t, "detached live turn delivered", func() bool {
		return len(e.in.Events(id)) > historyCount
	})

	// SIGTERM stops the detached worker cleanly (exit 0) and leaves the stream open.
	if err := syscall.Kill(pid, syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM %d: %v", pid, err)
	}
	var ws syscall.WaitStatus
	streamtest.WaitFor(t, "detached worker exits after SIGTERM", func() bool {
		wpid, err := syscall.Wait4(pid, &ws, syscall.WNOHANG, nil)
		return err == nil && wpid == pid
	})
	if !ws.Exited() || ws.ExitStatus() != 0 {
		t.Fatalf("detached worker status = %v (exit %d), want clean exit 0", ws, ws.ExitStatus())
	}
	if stored := e.in.Stored(id); len(stored) == 0 || stored[len(stored)-1] == streamtest.KindClose {
		t.Fatalf("stored kinds = %v, want stream left open after SIGTERM", stored)
	}
}

// TestAttachDetachSaysStillSendingUntilTheServerAcks: --detach says
// streaming only once the server acked the session; while it holds the
// first request, the command returns at its ack timeout saying the worker
// is still sending, and the worker delivers once the server answers.
func TestAttachDetachSaysStillSendingUntilTheServerAcks(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee"
	streamtest.AppendTo(t, e.transcript(e.repo, id), streamtest.ClaudeLine(e.repo, id, 1))
	release := e.in.Hold()
	t.Cleanup(release)

	var out bytes.Buffer
	if err := agentrun.DetachAttach(t.Context(), agentrun.DetachAttachConfig{
		Bin:        os.Args[0],
		Args:       []string{"-test.run=^TestAttachDetachHelper$", "--", attachCmd, "claude:" + id},
		Out:        &out,
		AckTimeout: 500 * time.Millisecond,
	}); err != nil {
		t.Fatalf("DetachAttach: %v", err)
	}
	pidMatch := regexp.MustCompile(`pid ([0-9]+)`).FindStringSubmatch(out.String())
	if pidMatch == nil {
		t.Fatalf("stdout = %q, want pid", out.String())
	}
	pid, err := strconv.Atoi(pidMatch[1])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGTERM) }) //nolint:errcheck // worker may already have exited
	if strings.Contains(out.String(), "streaming in the background") || !strings.Contains(out.String(), "still sending the session to Entire") {
		t.Fatalf("stdout = %q, want still sending while the server holds the session", out.String())
	}
	if n := len(e.in.Events(id)); n != 0 {
		t.Fatalf("events = %d before release, want 0", n)
	}

	release()
	streamtest.WaitFor(t, "the worker delivers once the server answers", func() bool {
		return len(e.in.Events(id)) >= 1
	})
	historyCount := len(e.in.Events(id))

	// Its streaming line went to a pipe nobody reads any more: the worker
	// survives that write (SIGPIPE ignored) and keeps streaming.
	streamtest.AppendTo(t, e.transcript(e.repo, id), streamtest.ClaudeLine(e.repo, id, 2))
	streamtest.WaitFor(t, "a later turn is delivered", func() bool {
		return len(e.in.Events(id)) > historyCount
	})
	if err := syscall.Kill(pid, syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM %d: %v", pid, err)
	}
	var ws syscall.WaitStatus
	streamtest.WaitFor(t, "the worker exits after SIGTERM", func() bool {
		wpid, err := syscall.Wait4(pid, &ws, syscall.WNOHANG, nil)
		return err == nil && wpid == pid
	})
	if !ws.Exited() || ws.ExitStatus() != 0 {
		t.Fatalf("worker status = %v (exit %d), want clean exit 0", ws, ws.ExitStatus())
	}
}

// TestAttachDetachReportsARefusal: a session the server refuses for good
// (403) before any ack stops the worker, which writes why; --detach returns
// that reason as an error at once, not "still sending" at its ack timeout.
func TestAttachDetachReportsARefusal(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "abababab-abab-4bab-8bab-abababababab"
	streamtest.AppendTo(t, e.transcript(e.repo, id), streamtest.ClaudeLine(e.repo, id, 1))
	e.in.FailNext(1_000_000, 403)

	var out bytes.Buffer
	start := time.Now()
	err := agentrun.DetachAttach(t.Context(), agentrun.DetachAttachConfig{
		Bin:        os.Args[0],
		Args:       []string{"-test.run=^TestAttachDetachHelper$", "--", attachCmd, "claude:" + id},
		Out:        &out,
		AckTimeout: 10 * time.Second,
	})
	if m := regexp.MustCompile(`pid ([0-9]+)`).FindStringSubmatch(out.String()); m != nil {
		if pid, perr := strconv.Atoi(m[1]); perr == nil {
			t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGTERM) }) //nolint:errcheck // a worker left by a failure
		}
	}
	if err == nil || !strings.Contains(err.Error(), "stopped before Entire had the session") || !strings.Contains(err.Error(), "403") {
		t.Fatalf("DetachAttach = %v (stdout %q), want the refusal (403)", err, out.String())
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("returned after %v: waited for the ack timeout", took)
	}
	if strings.Contains(out.String(), "still sending") {
		t.Fatalf("stdout = %q: still sending for a refused session", out.String())
	}
	if logs := streamtest.StatusLogs(t, e.repo); !strings.Contains(logs, "not streaming session "+id+": server refused the events: 403") {
		t.Fatalf("the worker's log doesn't say why it stopped:\n%s", logs)
	}
}
