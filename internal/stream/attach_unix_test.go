//go:build unix

package stream

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"os/signal"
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

// detachHelperRun runs TestAttachDetachHelper as the detached worker.
const detachHelperRun = "-test.run=^TestAttachDetachHelper$"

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
		return []string{detachHelperRun, "--", attachCmd, hostPIDFlag, strconv.Itoa(os.Getpid()), ref}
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

// attachThenCtrlC runs `entire stream attach <ref>` in the foreground,
// waits for id's first event, sends this process a SIGINT (a Ctrl-C), and
// returns how long attach took to return after it, and what it printed on
// stdout and stderr.
func attachThenCtrlC(t *testing.T, in *streamtest.Ingest, ref, id string) (took time.Duration, stdout, stderr string) {
	t.Helper()
	keep := make(chan os.Signal, 4) // a SIGINT Run doesn't take never kills the test
	signal.Notify(keep, syscall.SIGINT)
	defer signal.Stop(keep)
	var out, errout streamtest.SyncBuffer
	done := make(chan error, 1)
	go func() {
		done <- Run(t.Context(), []string{attachCmd, ref}, strings.NewReader(""), &out, &errout)
	}()
	streamtest.WaitFor(t, "history delivered", func() bool {
		select {
		case err := <-done:
			t.Fatalf("attach %s exited early: %v (stdout=%q, stderr=%q)", ref, err, out.String(), errout.String())
		default:
		}
		return len(in.Events(id)) >= 1
	})
	start := time.Now()
	if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("attach %s: %v (stderr=%q)", ref, err, errout.String())
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("attach %s did not return after Ctrl-C (stdout=%q)", ref, out.String())
	}
	return time.Since(start), out.String(), errout.String()
}

// A Ctrl-C on a foreground attach closes the session on the server, as a
// Ctrl-C after a launched agent quits does, and the terminal says so.
func TestAttachCtrlCClosesTheSession(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "abababab-abab-4bab-8bab-abababababab"
	streamtest.AppendTo(t, e.transcript(e.repo, id), streamtest.ClaudeLine(e.repo, id, 1))
	_, out, _ := attachThenCtrlC(t, e.in, "claude:"+id, id)
	if stored := e.in.Stored(id); len(stored) == 0 || stored[len(stored)-1] != streamtest.KindClose {
		t.Fatalf("stored kinds = %v, want the session closed", stored)
	}
	if !strings.Contains(out, "entire stream: Ctrl-C: winding up") {
		t.Fatalf("stdout = %q, want the wind-up said, as attach's other lines are", out)
	}
}

// A Ctrl-C on an attached Codex session whose turn still runs closes it at
// once, without waiting for the turn (Codex runs on: attach doesn't own it).
func TestAttachCodexCtrlCMidTurnClosesAtOnce(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "019d0000-0000-7000-8000-0000000000c1"
	codexRollout(t, e, id, true)
	took, _, errout := attachThenCtrlC(t, e.in, "codex:"+id, id)
	if took > 15*time.Second {
		t.Fatalf("attach took %v after Ctrl-C, want the running turn not waited for", took)
	}
	if !strings.Contains(errout, "closing the session without the rest of the turn") {
		t.Fatalf("stderr = %q, want the cut turn said on the terminal", errout)
	}
	// Codex still runs: streaming it again is another attach, not a resume
	// that would launch a second codex.
	if !strings.Contains(errout, "'entire stream attach codex:"+id+"'") || strings.Contains(errout, "-- resume") {
		t.Fatalf("stderr = %q, want attach's own command to stream it again", errout)
	}
	if stored := e.in.Stored(id); len(stored) == 0 || stored[len(stored)-1] != streamtest.KindClose {
		t.Fatalf("stored kinds = %v, want the session closed", stored)
	}
}

// codexRollout writes a Codex session's rollout in this checkout: a turn
// that has finished, or (running) one still going.
func codexRollout(t *testing.T, e *listEnv, id string, running bool) {
	t.Helper()
	codexHome := filepath.Join(t.TempDir(), "codex-home")
	t.Setenv("CODEX_HOME", codexHome)
	rollout := streamtest.WriteCodexRollout(t, codexHome, id, e.repo)
	lines := []string{
		`{"timestamp":"2030-01-02T03:04:05.000Z","type":"session_meta","payload":{"id":"` + id + `","cwd":"` + strings.ReplaceAll(e.repo, `\`, `\\`) + `","source":"cli"}}`,
		`{"timestamp":"2030-01-02T03:04:06.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t1"}}`,
		`{"timestamp":"2030-01-02T03:04:06.000Z","type":"turn_context","payload":{"turn_id":"t1","model":"model-1"}}`,
		`{"timestamp":"2030-01-02T03:04:07.000Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"still working"}]}}`,
		`{"timestamp":"2030-01-02T03:04:07.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t1","item":{"type":"UserMessage","id":"u1","content":[{"type":"text","text":"still working"}]}}}`,
	}
	if !running {
		lines = append(lines, `{"timestamp":"2030-01-02T03:04:08.000Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"t1"}}`)
	}
	if err := os.WriteFile(rollout, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

// A Ctrl-C on an attached Codex session between turns closes it promptly,
// and says nothing of a cut turn.
func TestAttachCodexCtrlCIdleCloses(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "019d0000-0000-7000-8000-0000000000c2"
	codexRollout(t, e, id, false)
	took, _, errout := attachThenCtrlC(t, e.in, "codex:"+id, id)
	if took > 15*time.Second {
		t.Fatalf("attach took %v after Ctrl-C", took)
	}
	if strings.Contains(errout, "without the rest of") {
		t.Fatalf("stderr = %q, want no cut turn", errout)
	}
	if stored := e.in.Stored(id); len(stored) == 0 || stored[len(stored)-1] != streamtest.KindClose {
		t.Fatalf("stored kinds = %v, want the session closed", stored)
	}
}

// stop --close on a detached Codex attach whose turn still runs closes it
// at once, as a Ctrl-C does: the close request ends the turn's drain too.
func TestStopCloseCodexMidTurn(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "019d0000-0000-7000-8000-0000000000c3"
	codexRollout(t, e, id, true)
	var out bytes.Buffer
	if err := agentrun.DetachAttach(t.Context(), agentrun.DetachAttachConfig{
		Bin:  os.Args[0],
		Args: []string{detachHelperRun, "--", attachCmd, hostPIDFlag, strconv.Itoa(os.Getpid()), "codex:" + id},
		Ref:  "codex:" + id,
		Out:  &out,
	}); err != nil {
		t.Fatalf("DetachAttach: %v", err)
	}
	m := regexp.MustCompile(`pid ([0-9]+)`).FindStringSubmatch(out.String())
	if m == nil {
		t.Fatalf("stdout = %q, want pid", out.String())
	}
	pid, _ := strconv.Atoi(m[1]) //nolint:errcheck // digits by the pattern
	streamtest.WaitFor(t, "history delivered", func() bool { return len(e.in.Events(id)) >= 1 })
	start := time.Now()
	var stopOut bytes.Buffer
	if err := Run(t.Context(), []string{stopCmd, closeFlag, "codex:" + id}, strings.NewReader(""), &stopOut, &stopOut); err != nil {
		t.Fatalf("stop --close: %v (%s)", err, stopOut.String())
	}
	if took := time.Since(start); took > 15*time.Second {
		t.Fatalf("stop --close took %v, want the running turn not waited for", took)
	}
	reaped(t, pid)
	if stored := e.in.Stored(id); len(stored) == 0 || stored[len(stored)-1] != streamtest.KindClose {
		t.Fatalf("stored kinds = %v, want the session closed", stored)
	}
}

// A detached attach with --host-pid (a plugin's) closes the session when
// its host exits, crashed or killed included, and exits cleanly: no end
// signal is needed from the host.
func TestAttachDetachHostPIDClosesWhenTheHostExits(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "abababab-abab-4bab-8bab-abababababab"
	host := exec.CommandContext(t.Context(), "sleep", "60")
	if err := host.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { _ = host.Wait() }() //nolint:errcheck // killed below
	pid := detachAttach(t, e, id, hostPIDFlag, strconv.Itoa(host.Process.Pid))

	_ = host.Process.Kill() //nolint:errcheck // the host's death is the point
	if !reaped(t, pid) {
		t.Fatal("the worker didn't exit cleanly")
	}
	if stored := e.in.Stored(id); stored[len(stored)-1] != streamtest.KindClose {
		t.Fatalf("stored kinds = %v, want the session closed", stored)
	}
}

// --host-pid naming no running process is refused before anything streams.
func TestAttachHostPIDMustBeRunning(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "bcbcbcbc-bcbc-4cbc-8cbc-bcbcbcbcbcbc"
	streamtest.AppendTo(t, e.transcript(e.repo, id), streamtest.ClaudeLine(e.repo, id, 1))
	gone := exec.CommandContext(t.Context(), "true")
	if err := gone.Run(); err != nil {
		t.Fatal(err)
	}
	for _, pid := range []string{strconv.Itoa(gone.Process.Pid), "-1", "-" + strconv.Itoa(os.Getpid())} {
		err := Run(t.Context(), []string{attachCmd, hostPIDFlag, pid, "claude:" + id}, strings.NewReader(""), io.Discard, io.Discard)
		if err == nil || !strings.Contains(err.Error(), hostPIDFlag) {
			t.Fatalf("--host-pid %s: err = %v, want it refused", pid, err)
		}
	}
	if n := len(e.in.Events(id)); n != 0 {
		t.Fatalf("%d events sent, want none", n)
	}
}
