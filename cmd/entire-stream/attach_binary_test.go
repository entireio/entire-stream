//go:build unix

package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// These tests run the built entire-stream binary, as `entire stream attach`
// runs it, against fixture sessions (Claude transcripts, a fake opencode)
// and an httptest model of entire-api: what the in-process tests can't
// show, the real process, its detached worker and its signals. Unix only:
// the fakes are shell scripts.

var (
	binPath  string
	errBuild error
)

// binary is entire-stream as TestMain built it.
func binary(t *testing.T) string {
	t.Helper()
	if errBuild != nil {
		t.Fatal(errBuild)
	}
	return binPath
}

// TestMain builds entire-stream once, before any test changes the
// environment (LiveEnv moves HOME, where go keeps its caches, and the
// current folder).
func TestMain(m *testing.M) {
	if dir, err := os.MkdirTemp("", "entire-stream-bin"); err != nil {
		errBuild = err
	} else {
		binPath = filepath.Join(dir, "entire-stream")
		if out, err := exec.Command("go", "build", "-o", binPath, ".").CombinedOutput(); err != nil { //nolint:noctx // a build, before the tests
			errBuild = fmt.Errorf("go build: %w\n%s", err, out)
		}
	}
	code := m.Run()
	if binPath != "" {
		_ = os.RemoveAll(filepath.Dir(binPath))
	}
	os.Exit(code)
}

// binEnv is a checkout with Claude's home, the fake entire and an ingest,
// as `entire stream` runs in (streamtest.LiveEnv).
type binEnv struct {
	repo, home string
	in         *streamtest.Ingest
	api        string
}

func newBinEnv(t *testing.T, fakeAgent string) *binEnv {
	t.Helper()
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	in, api := streamtest.NewIngest(t)
	e := &binEnv{repo: repo, home: filepath.Join(t.TempDir(), "claude-home"), in: in, api: api}
	streamtest.LiveEnv(t, repo, fakeAgent, api, e.home)
	for _, env := range []string{"CLAUDE_CODE_SESSION_ID", "CODEX_THREAD_ID", "OPENCODE_SESSION_ID", "PI_SESSION_ID", "CURSOR_CONVERSATION_ID"} {
		t.Setenv(env, "")
	}
	return e
}

// claudeSession writes a fixture Claude transcript of two turns for id,
// launched in the checkout.
func (e *binEnv) claudeSession(t *testing.T, id string) {
	t.Helper()
	path := filepath.Join(e.home, "projects", streamtest.ClaudeProjectDir(e.repo), id+".jsonl")
	streamtest.AppendTo(t, path, streamtest.ClaudeLine(e.repo, id, 1), streamtest.ClaudeLine(e.repo, id, 2))
}

// running is a foreground attach: its stdout and stderr, and its end.
type running struct {
	cmd      *exec.Cmd
	out, err streamtest.SyncBuffer
	done     chan error
}

func (e *binEnv) start(t *testing.T, env []string, args ...string) *running {
	t.Helper()
	r := &running{done: make(chan error, 1)}
	r.cmd = exec.Command(binary(t), args...) //nolint:noctx // stopped by signal, or killed in cleanup
	r.cmd.Env = append(os.Environ(), env...)
	r.cmd.Stdout, r.cmd.Stderr = &r.out, &r.err
	if err := r.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { r.done <- r.cmd.Wait() }()
	t.Cleanup(func() {
		_ = r.cmd.Process.Kill() //nolint:errcheck // it may have exited
		if err := <-r.done; err != nil {
			t.Logf("attach ended: %v", err) // killed here, or its exit already checked
		}
	})
	return r
}

// interrupt sends SIGINT and waits for the exit.
func (r *running) interrupt(t *testing.T) error {
	t.Helper()
	if err := r.cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-r.done:
		r.done <- err // for the cleanup
		return err
	case <-time.After(20 * time.Second):
		t.Fatalf("attach did not stop on SIGINT (stdout=%q, stderr=%q)", r.out.String(), r.err.String())
		return nil
	}
}

// detach runs `attach --detach ref` to its end: its output, its error, and
// how long it took; the worker it leaves is stopped in cleanup.
func (e *binEnv) detach(t *testing.T, env []string, ref string) (string, time.Duration, error) {
	t.Helper()
	cmd := exec.Command(binary(t), "attach", "--detach", ref) //nolint:noctx // bounded by its own timeouts (60 s, then 20 s)
	cmd.Env = append(os.Environ(), env...)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	start := time.Now()
	err := cmd.Run()
	took := time.Since(start)
	if m := regexp.MustCompile(`pid ([0-9]+)`).FindStringSubmatch(out.String()); m != nil {
		if pid, perr := strconv.Atoi(m[1]); perr == nil {
			t.Cleanup(func() { stopWorker(t, pid) })
		}
	}
	return out.String(), took, err
}

// stopWorker ends a detached worker (not this process's child: it can't be
// waited for) and waits until it is gone.
func stopWorker(t *testing.T, pid int) {
	t.Helper()
	_ = syscall.Kill(pid, syscall.SIGTERM) //nolint:errcheck // it may have exited
	deadline := time.Now().Add(10 * time.Second)
	for syscall.Kill(pid, 0) == nil {
		if time.Now().After(deadline) {
			_ = syscall.Kill(pid, syscall.SIGKILL) //nolint:errcheck // last resort
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func exitCode(err error) int {
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	if err != nil {
		return -1
	}
	return 0
}

const (
	startingLine  = "entire stream: starting (streaming follows once Entire has the session)"
	streamingLine = "entire stream: streaming\n"
)

// Foreground attach: the starting line, then the link at once; streaming
// only once the server acked the session (none while it holds the first
// request), once; SIGINT stops it cleanly and leaves the session open.
func TestBinaryAttachSaysStreamingOnceAcked(t *testing.T) {
	e := newBinEnv(t, "")
	const id = "b1b1b1b1-b1b1-4b1b-8b1b-b1b1b1b1b1b1"
	e.claudeSession(t, id)
	release := e.in.Hold()
	t.Cleanup(release)

	r := e.start(t, nil, "attach", "claude:"+id)
	streamtest.WaitFor(t, "the live link", func() bool { return strings.Contains(r.out.String(), "entire stream: live: session "+id) })
	if !strings.HasPrefix(r.out.String(), startingLine+"\n") {
		t.Fatalf("stdout = %q, want the starting line first", r.out.String())
	}
	streamtest.WaitFor(t, "a request held", func() bool { return e.in.Pending() > 0 })
	time.Sleep(300 * time.Millisecond)
	if strings.Contains(r.out.String(), streamingLine) {
		t.Fatalf("stdout = %q: streaming while the server holds the session", r.out.String())
	}
	release()
	streamtest.WaitFor(t, "the streaming line", func() bool { return strings.Contains(r.out.String(), streamingLine) })
	if err := r.interrupt(t); err != nil {
		t.Fatalf("attach exited %v (stderr=%q)", err, r.err.String())
	}
	if n := strings.Count(r.out.String(), streamingLine); n != 1 {
		t.Fatalf("stdout = %q: streaming said %d times", r.out.String(), n)
	}
	if !strings.Contains(r.err.String(), "open (the next run resumes it)") {
		t.Fatalf("stderr = %q, want the session left open", r.err.String())
	}
}

// --detach: acked, it says streaming in the background and exits 0.
func TestBinaryDetachSaysStreamingOnceAcked(t *testing.T) {
	e := newBinEnv(t, "")
	const id = "b2b2b2b2-b2b2-4b2b-8b2b-b2b2b2b2b2b2"
	e.claudeSession(t, id)
	out, _, err := e.detach(t, nil, "claude:"+id)
	if err != nil {
		t.Fatalf("attach --detach: %v\n%s", err, out)
	}
	if !strings.Contains(out, "entire stream: live: session "+id) || !strings.Contains(out, "entire stream: streaming in the background (pid ") {
		t.Fatalf("output = %q, want the link, then streaming in the background", out)
	}
	if len(e.in.Events(id)) == 0 {
		t.Fatal("nothing delivered when --detach said streaming")
	}
}

// --detach whose server holds the session, and one whose server keeps
// failing it (503, retried): each says still sending after its 20 s and
// exits 0. The failing one is then refused for good (403): its worker
// stops, its log saying why, as "still sending" said it would, the worker
// carrying on (the held one delivers once released). Run side by side,
// each with its own ingest.
func TestBinaryDetachSaysStillSendingUntilAcked(t *testing.T) {
	e := newBinEnv(t, "")
	const heldID, failingID = "b3b3b3b3-b3b3-4b3b-8b3b-b3b3b3b3b3b3", "b4b4b4b4-b4b4-4b4b-8b4b-b4b4b4b4b4b4"
	e.claudeSession(t, heldID)
	e.claudeSession(t, failingID)
	release := e.in.Hold()
	t.Cleanup(release)
	failing, failingAPI := streamtest.NewIngest(t)
	failing.FailNext(1_000_000, 503)

	type result struct {
		out  string
		err  error
		took time.Duration
	}
	var held, failed result
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		held.out, held.took, held.err = e.detach(t, nil, "claude:"+heldID)
	}()
	go func() {
		defer wg.Done()
		failed.out, failed.took, failed.err = e.detach(t, []string{"ENTIRE_STREAM_API=" + failingAPI}, "claude:"+failingID)
	}()
	wg.Wait()
	for name, r := range map[string]result{"held": held, "failing": failed} {
		if r.err != nil {
			t.Fatalf("%s: attach --detach: %v\n%s", name, r.err, r.out)
		}
		if strings.Contains(r.out, "streaming in the background") || !strings.Contains(r.out, "still sending the session to Entire") {
			t.Fatalf("%s: output = %q, want still sending", name, r.out)
		}
		if r.took < 15*time.Second {
			t.Fatalf("%s: returned after %v, before its ack timeout", name, r.took)
		}
	}
	if failing.Failed() == 0 {
		t.Fatal("the failing server was never asked")
	}
	m := regexp.MustCompile(`pid ([0-9]+)`).FindStringSubmatch(failed.out)
	if m == nil {
		t.Fatalf("no pid in %q", failed.out)
	}
	pid, err := strconv.Atoi(m[1])
	if err != nil {
		t.Fatal(err)
	}
	failing.FailNext(1_000_000, 403)
	streamtest.WaitFor(t, "the refused worker stopped", func() bool { return syscall.Kill(pid, 0) != nil })
	if logs := streamtest.StatusLogs(t, e.repo); !strings.Contains(logs, "not streaming session "+failingID+": server refused the events: 403") {
		t.Fatalf("the worker's log doesn't say why it stopped:\n%s", logs)
	}
	release()
	streamtest.WaitFor(t, "the held session delivered once released", func() bool { return len(e.in.Events(heldID)) > 0 })
}

// --detach whose worker ends before the server acked anything: an error,
// exit 1, not success. Stopped by a signal, the worker gives no reason;
// refused for good (403), it stops at once and says why, well before the
// 20 s ack timeout.
func TestBinaryDetachFailsWhenTheWorkerStops(t *testing.T) {
	e := newBinEnv(t, "")
	const stoppedID, forbiddenID = "b5b5b5b5-b5b5-4b5b-8b5b-b5b5b5b5b5b5", "b6b6b6b6-b6b6-4b6b-8b6b-b6b6b6b6b6b6"
	e.claudeSession(t, stoppedID)
	e.claudeSession(t, forbiddenID)

	t.Run("stopped", func(t *testing.T) {
		release := e.in.Hold()
		defer release()
		go func() {
			// The worker is the one attach process for this session.
			for range 200 {
				out, err := exec.Command("pgrep", "-f", "attach claude:"+stoppedID).Output() //nolint:noctx // bounded loop
				if err != nil {
					out = nil // none yet (pgrep exits 1)
				}
				if pids := strings.Fields(string(out)); len(pids) > 0 {
					time.Sleep(500 * time.Millisecond)
					for _, p := range pids {
						if pid, err := strconv.Atoi(p); err == nil {
							_ = syscall.Kill(pid, syscall.SIGTERM) //nolint:errcheck // it may have exited
						}
					}
					return
				}
				time.Sleep(50 * time.Millisecond)
			}
		}()
		out, _, err := e.detach(t, nil, "claude:"+stoppedID)
		if exitCode(err) != 1 || !strings.Contains(out, "stopped before Entire had the session") {
			t.Fatalf("exit %d, output = %q, want exit 1 and stopped before Entire had the session", exitCode(err), out)
		}
	})

	t.Run("refused for good", func(t *testing.T) {
		forbidding, api := streamtest.NewIngest(t)
		forbidding.FailNext(1_000_000, 403)
		out, took, err := e.detach(t, []string{"ENTIRE_STREAM_API=" + api}, "claude:"+forbiddenID)
		if exitCode(err) != 1 || !strings.Contains(out, "stopped before Entire had the session") || !strings.Contains(out, "403") {
			t.Fatalf("exit %d, output = %q, want exit 1 and why (403)", exitCode(err), out)
		}
		if took > 10*time.Second {
			t.Fatalf("returned after %v: waited out the ack timeout", took)
		}
		if logs := streamtest.StatusLogs(t, e.repo); !strings.Contains(logs, "not streaming session "+forbiddenID+": server refused the events: 403") {
			t.Fatalf("the worker's log doesn't say why it stopped:\n%s", logs)
		}
	})
}

// OpenCode: attach says streaming only once the conversation is acked, not
// session.open alone (its log is filled before its stream starts): the
// first request carries it.
func TestBinaryAttachOpenCodeSendsTheConversationFirst(t *testing.T) {
	fc := streamtest.NewFakeOpenCode(t, streamtest.OpenCode1Version, "")
	e := newBinEnv(t, fc.Bin)
	id := streamtest.OpenCode1ID
	fc.List(t, id+"@"+e.repo+"@1000")
	fc.ExportAs(t, id, "v1_1.json")
	fc.TouchDB(t)
	fc.SlowExports(t, "0.5")
	release := e.in.Hold()
	t.Cleanup(release)

	r := e.start(t, nil, "attach", "opencode:"+id)
	streamtest.WaitFor(t, "a request held", func() bool { return e.in.Pending() > 0 })
	time.Sleep(300 * time.Millisecond)
	if strings.Contains(r.out.String(), streamingLine) {
		t.Fatalf("stdout = %q: streaming while the server holds the session", r.out.String())
	}
	release()
	streamtest.WaitFor(t, "the streaming line", func() bool { return strings.Contains(r.out.String(), streamingLine) })
	atStreaming := e.in.Stored(id)
	if err := r.interrupt(t); err != nil {
		t.Fatalf("attach exited %v (stderr=%q)", err, r.err.String())
	}
	if len(atStreaming) < 2 || len(atStreaming) != len(e.in.Stored(id)) {
		t.Fatalf("stored %v when attach said streaming, %v in the end: want the whole conversation at streaming", atStreaming, e.in.Stored(id))
	}
}

// OpenCode: SIGINT while its first export runs (before its stream starts)
// stops attach without a "cannot start its stream" refusal.
func TestBinaryAttachOpenCodeInterruptedDuringTheFirstExport(t *testing.T) {
	fc := streamtest.NewFakeOpenCode(t, streamtest.OpenCode1Version, "")
	e := newBinEnv(t, fc.Bin)
	id := streamtest.OpenCode1ID
	fc.List(t, id+"@"+e.repo+"@1000")
	fc.ExportAs(t, id, "v1_1.json")
	fc.TouchDB(t)
	// Each list and export takes 3 s: the link is printed after the list,
	// before the follow's first export, so an interrupt 1 s after the link
	// lands inside that export.
	fc.SlowExports(t, "3")
	r := e.start(t, nil, "attach", "opencode:"+id)
	streamtest.WaitFor(t, "the live link", func() bool { return strings.Contains(r.out.String(), "entire stream: live: session "+id) })
	time.Sleep(time.Second)
	if err := r.interrupt(t); err != nil {
		t.Fatalf("attach exited %v (stderr=%q)", err, r.err.String())
	}
	logs := streamtest.StatusLogs(t, e.repo)
	if strings.Contains(logs+r.err.String(), "cannot start its stream") {
		t.Fatalf("an interrupt reported as a refusal:\n%s\n%s", logs, r.err.String())
	}
	if len(e.in.Stored(id)) != 0 {
		t.Fatalf("stored %v: the stream started before the interrupt", e.in.Stored(id))
	}
}
