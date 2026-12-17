//go:build unix

package stream

import (
	"bytes"
	"errors"
	"fmt"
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
	codexHome := filepath.Join(t.TempDir(), "codex-home")
	t.Setenv("CODEX_HOME", codexHome)
	rollout := streamtest.WriteCodexRollout(t, codexHome, id, e.repo)
	meta := `{"timestamp":"2030-01-02T03:04:05.000Z","type":"session_meta","payload":{"id":"` + id + `","cwd":"` + strings.ReplaceAll(e.repo, `\`, `\\`) + `","source":"cli"}}`
	turn := strings.Join([]string{
		meta,
		`{"timestamp":"2030-01-02T03:04:06.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t1"}}`,
		`{"timestamp":"2030-01-02T03:04:06.000Z","type":"turn_context","payload":{"turn_id":"t1","model":"model-1"}}`,
		`{"timestamp":"2030-01-02T03:04:07.000Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"still working"}]}}`,
		`{"timestamp":"2030-01-02T03:04:07.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t1","item":{"type":"UserMessage","id":"u1","content":[{"type":"text","text":"still working"}]}}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(rollout, []byte(turn), 0o600); err != nil {
		t.Fatal(err)
	}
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

// With --end-on-stdin-eof, the host closing attach's stdin (its session
// ended) closes the session on the server, and attach returns.
func TestAttachEndOnStdinEOFClosesTheSession(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "cdcdcdcd-cdcd-4dcd-8dcd-cdcdcdcdcdcd"
	streamtest.AppendTo(t, e.transcript(e.repo, id), streamtest.ClaudeLine(e.repo, id, 1))
	stdin, host := io.Pipe()
	var out, errout streamtest.SyncBuffer
	done := make(chan error, 1)
	go func() {
		done <- Run(t.Context(), []string{attachCmd, endOnEOFFlag, "claude:" + id}, stdin, &out, &errout)
	}()
	streamtest.WaitFor(t, "history delivered", func() bool { return len(e.in.Events(id)) >= 1 })
	if stored := e.in.Stored(id); stored[len(stored)-1] == streamtest.KindClose {
		t.Fatalf("stored kinds = %v before EOF, want open", stored)
	}
	_ = host.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("attach: %v (stderr=%q)", err, errout.String())
		}
	case <-time.After(30 * time.Second):
		t.Fatal("attach did not return after stdin closed")
	}
	if stored := e.in.Stored(id); stored[len(stored)-1] != streamtest.KindClose {
		t.Fatalf("stored kinds = %v, want the session closed", stored)
	}
}

func TestAttachEndOnStdinEOFRefusesDetach(t *testing.T) {
	clearCallerSessionEnvs(t)
	err := Run(t.Context(), []string{attachCmd, "--detach", endOnEOFFlag, "claude:11111111-1111-4111-8111-111111111111"}, strings.NewReader(""), io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), endOnEOFFlag) {
		t.Fatalf("err = %v, want --detach with --end-on-stdin-eof refused", err)
	}
}

// TestAttachHostGoneHelper is re-executed by TestAttachHostGoneClosesTheSession
// as the attach worker a plugin host starts: its stdin and stdout are the
// host's pipes.
func TestAttachHostGoneHelper(t *testing.T) {
	if os.Getenv("ENTIRE_TEST_ATTACH_HOST") != "1" {
		return
	}
	i := slices.Index(os.Args, "--")
	if err := Run(t.Context(), os.Args[i+1:], os.Stdin, os.Stdout, os.Stderr); err != nil {
		os.Exit(3)
	}
}

// A host that dies (SIGKILL, a crash) closes both its ends: the worker's
// stdin reaches EOF and its stdout has no reader. The worker still closes
// the session (a write to the dead stdout doesn't kill it) and exits, so
// it never outlives the host holding the session's lock.
func TestAttachHostGoneClosesTheSession(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "dededede-dede-4ede-8ede-dededededede"
	streamtest.AppendTo(t, e.transcript(e.repo, id), streamtest.ClaudeLine(e.repo, id, 1))
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestAttachHostGoneHelper$", "--", attachCmd, endOnEOFFlag, "claude:"+id)
	cmd.Env = append(os.Environ(), "ENTIRE_TEST_ATTACH_HOST=1")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	streamtest.WaitFor(t, "history delivered", func() bool { return len(e.in.Events(id)) >= 1 })
	_ = stdout.Close() // the host is gone: no reader
	_ = stdin.Close()
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	select {
	case err := <-exited:
		if err != nil {
			t.Fatalf("worker: %v, want a clean exit", err)
		}
	case <-time.After(30 * time.Second):
		_ = cmd.Process.Kill() //nolint:errcheck // failing anyway
		t.Fatal("worker outlived its host")
	}
	if stored := e.in.Stored(id); stored[len(stored)-1] != streamtest.KindClose {
		t.Fatalf("stored kinds = %v, want the session closed", stored)
	}
}

// pluginHost starts `attach --end-on-stdin-eof claude:<id>` as a plugin host
// does: in its own process group, stdin a pipe the host holds, stdout read.
type pluginHost struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	exited chan error
}

func startPluginHost(t *testing.T, id string) *pluginHost {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestAttachHostGoneHelper$", "--", attachCmd, endOnEOFFlag, "claude:"+id)
	cmd.Env = append(os.Environ(), "ENTIRE_TEST_ATTACH_HOST=1")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stdout = io.Discard
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	h := &pluginHost{cmd: cmd, stdin: stdin, exited: make(chan error, 1)}
	go func() { h.exited <- cmd.Wait() }()
	t.Cleanup(func() { _ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }) //nolint:errcheck // gone already, mostly
	return h
}

// group signals the child's process group, as Claude Code ends a held
// child's tree and the other plugins stop theirs.
func (h *pluginHost) group(t *testing.T, sig syscall.Signal) {
	t.Helper()
	// No group (ESRCH), or only an unreaped zombie in it (EPERM on macOS):
	// all gone already.
	if err := syscall.Kill(-h.cmd.Process.Pid, sig); err != nil && !errors.Is(err, syscall.ESRCH) && !errors.Is(err, syscall.EPERM) {
		t.Fatal(err)
	}
}

// tree signals the child's process group and every process descended from
// it, in a session of its own or not, as Claude Code ends a held child's
// tree as it exits.
func (h *pluginHost) tree(t *testing.T, sig syscall.Signal) {
	t.Helper()
	for _, pid := range h.descendants(t) {
		_ = syscall.Kill(pid, sig) //nolint:errcheck // one gone already is fine
	}
	_ = syscall.Kill(h.cmd.Process.Pid, sig) //nolint:errcheck // gone already is fine
	h.group(t, sig)
}

// started waits for session id's history on the server, and for the
// launcher to be gone: the worker is no longer the host's then. A real one
// is gone in milliseconds, long before a host quits or a person runs off;
// a -race test binary takes longer.
func (h *pluginHost) started(t *testing.T, e *listEnv, id string) {
	t.Helper()
	streamtest.WaitFor(t, "history delivered", func() bool { return len(e.in.Events(id)) >= 1 })
	streamtest.WaitFor(t, "the launcher gone", func() bool { return len(h.descendants(t)) == 0 })
}

// descendants are the processes descended from the child, by their parents.
func (h *pluginHost) descendants(t *testing.T) []int {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), "ps", "-A", "-o", "pid=,ppid=").Output()
	if err != nil {
		t.Fatal(err)
	}
	children := map[int][]int{}
	for line := range strings.Lines(string(out)) {
		var pid, ppid int
		if _, err := fmt.Sscan(line, &pid, &ppid); err == nil {
			children[ppid] = append(children[ppid], pid)
		}
	}
	var all []int
	for todo := children[h.cmd.Process.Pid]; len(todo) > 0; todo = todo[1:] {
		all = append(all, todo[0])
		todo = append(todo, children[todo[0]]...)
	}
	return all
}

// waitStreamer waits until no running process holds session id's stream.
func waitStreamer(t *testing.T, repo, id string) {
	t.Helper()
	streams, err := os.OpenRoot(filepath.Join(repo, ".entire", "tmp", "streams"))
	if err != nil {
		t.Fatal(err)
	}
	defer streams.Close()
	streamtest.WaitFor(t, "the streamer gone", func() bool {
		_, running := agentrun.LiveHolder(streams, id)
		return !running
	})
}

// Claude Code, exiting, closes a held child's stdin, SIGTERMs its tree
// (its process group and every descendant) about 20 ms later and SIGKILLs it
// about 0.6 s after that: too soon for the settle and the close. The
// session is closed all the same.
func TestAttachClaudeCodeExitClosesTheSession(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "efefefef-efef-4fef-8fef-efefefefefef"
	streamtest.AppendTo(t, e.transcript(e.repo, id), streamtest.ClaudeLine(e.repo, id, 1))
	h := startPluginHost(t, id)
	h.started(t, e, id)
	_ = h.stdin.Close()
	time.Sleep(20 * time.Millisecond)
	h.tree(t, syscall.SIGTERM)
	time.Sleep(600 * time.Millisecond)
	h.tree(t, syscall.SIGKILL)
	streamtest.WaitFor(t, "the session closed", func() bool {
		stored := e.in.Stored(id)
		return len(stored) > 0 && stored[len(stored)-1] == streamtest.KindClose
	})
	waitStreamer(t, e.repo, id)
}

// `/entire stream off` SIGTERMs the group with stdin open: the stream stops
// and stays open, and nothing of attach is left running.
func TestAttachEndOnEOFSIGTERMLeavesItOpen(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "f0f0f0f0-f0f0-4f0f-8f0f-f0f0f0f0f0f0"
	streamtest.AppendTo(t, e.transcript(e.repo, id), streamtest.ClaudeLine(e.repo, id, 1))
	h := startPluginHost(t, id)
	h.started(t, e, id)
	h.group(t, syscall.SIGTERM)
	select {
	case err := <-h.exited:
		t.Logf("attach exited: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("attach outlived the SIGTERM")
	}
	waitStreamer(t, e.repo, id)
	if stored := e.in.Stored(id); slices.Contains(stored, streamtest.KindClose) {
		t.Fatalf("stored kinds = %v, want the session left open", stored)
	}
}

// A plugin's kill after its wait (SIGKILL to the group, stdin still open)
// leaves no attach behind holding the session.
func TestAttachEndOnEOFKilledLeavesNothingRunning(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "f1f1f1f1-f1f1-4f1f-8f1f-f1f1f1f1f1f1"
	streamtest.AppendTo(t, e.transcript(e.repo, id), streamtest.ClaudeLine(e.repo, id, 1))
	h := startPluginHost(t, id)
	h.started(t, e, id)
	h.group(t, syscall.SIGKILL)
	waitStreamer(t, e.repo, id)
	if stored := e.in.Stored(id); slices.Contains(stored, streamtest.KindClose) {
		t.Fatalf("stored kinds = %v, want the session left open", stored)
	}
}
