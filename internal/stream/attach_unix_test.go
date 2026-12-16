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

// attach --detach --share returns once the session is shared: its output
// has the live link, then the public link and the warning, then the stop
// command.
func TestAttachDetachSharePrintsThePublicLink(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	t.Setenv("ENTIRE_WEB_BASE_URL", "https://web.example")
	const id = "dededede-dede-4ede-8ede-dededededede"
	streamtest.AppendTo(t, e.transcript(e.repo, id), streamtest.ClaudeLine(e.repo, id, 1))

	var out bytes.Buffer
	if err := agentrun.DetachAttach(t.Context(), agentrun.DetachAttachConfig{
		Bin:  os.Args[0],
		Args: []string{"-test.run=^TestAttachDetachHelper$", "--", attachCmd, shareArg, "claude:" + id},
		Out:  &out,
	}); err != nil {
		t.Fatalf("DetachAttach: %v", err)
	}
	t.Logf("attach --detach --share stdout:\n%s", out.String())
	pidMatch := regexp.MustCompile(`in the background \(pid ([0-9]+)\)`).FindStringSubmatch(out.String())
	if pidMatch == nil {
		t.Fatalf("stdout = %q, want pid", out.String())
	}
	pid, err := strconv.Atoi(pidMatch[1])
	if err != nil {
		t.Fatal(err)
	}
	defer stopWorker(t, pid)
	got := out.String()
	live, public, stop := strings.Index(got, "entire stream: live: session "+id), strings.Index(got, "entire stream: "+shareLink(id)+"\n"), strings.Index(got, "streaming in the background")
	if live < 0 || public < live || stop < public || !strings.Contains(got, "redaction is the only filter") {
		t.Fatalf("stdout = %q, want the live link, the public link and warning, then the stop command", got)
	}
	if shares := e.in.Shares(); len(shares) != 1 || !shares[0].Opened {
		t.Fatalf("share requests %+v, want one POST after the session's open", shares)
	}
}

// stopWorker stops detached worker pid with SIGTERM and waits for it to
// exit cleanly; one still running after 10 s fails the test and is killed.
func stopWorker(t *testing.T, pid int) {
	t.Helper()
	if err := syscall.Kill(pid, syscall.SIGTERM); err != nil {
		t.Errorf("SIGTERM %d: %v", pid, err)
		return
	}
	var ws syscall.WaitStatus
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		wpid, err := syscall.Wait4(pid, &ws, syscall.WNOHANG, nil)
		if err != nil || wpid == pid {
			if err != nil {
				t.Errorf("wait for detached worker %d: %v", pid, err)
			} else if !ws.Exited() || ws.ExitStatus() != 0 {
				t.Errorf("detached worker status = %v, want a clean exit", ws)
			}
			return
		}
		if time.Now().After(deadline) {
			_ = syscall.Kill(pid, syscall.SIGKILL) //nolint:errcheck // it may exit meanwhile
			_, _ = syscall.Wait4(pid, &ws, 0, nil) //nolint:errcheck // reap it
			t.Errorf("detached worker %d still running 10 s after SIGTERM", pid)
			return
		}
	}
}
