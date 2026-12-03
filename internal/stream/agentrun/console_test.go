//nolint:goconst // test values
package agentrun

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/entireapi"
	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// runConsoleRig runs RunConsole with a fake driver and a Follow that
// waits for its end; the terminal is a pipe.
type runConsoleRig struct {
	console *streamtest.Console
	driver  *fakeDriver
	repo    string
	in      *io.PipeWriter
	out     *syncWriter
	done    chan error
}

func startConsole(t *testing.T, mutate func(*ConsoleConfig)) *runConsoleRig {
	t.Helper()
	return startConsoleIn(t, streamtest.Checkout(t), mutate)
}

// startConsoleIn is startConsole in checkout dir.
func startConsoleIn(t *testing.T, dir string, mutate func(*ConsoleConfig)) *runConsoleRig {
	t.Helper()
	console, api := streamtest.NewConsole(t, streamtest.ConsoleOptions{})
	streamtest.LiveEnv(t, dir, "", api, t.TempDir())
	project, err := ResolveCheckout(t.Context(), ".")
	if err != nil {
		t.Fatal(err)
	}
	inR, inW := io.Pipe()
	r := &runConsoleRig{console: console, driver: newFakeDriver(), repo: project.Repo, in: inW, out: &syncWriter{w: &bytes.Buffer{}}, done: make(chan error, 1)}
	cfg := ConsoleConfig{Project: project, Status: NewStatus(r.out, "Claude", "claude", ""), Agent: "Claude", Product: "Claude Code",
		Program: "claude", SessionID: consoleID, Driver: r.driver, Machine: "devbox", MinVersion: "2.1.333",
		Update: "claude update", Install: "curl -fsSL https://claude.ai/install.sh | bash", In: inR, Out: r.out,
		Follow: func(ctx context.Context, _ string, _ *LinkStarter, end <-chan struct{}) error {
			select {
			case <-ctx.Done():
			case <-end:
			}
			return nil
		}}
	if mutate != nil {
		mutate(&cfg)
	}
	go func() { r.done <- RunConsole(t.Context(), cfg) }()
	t.Cleanup(func() {
		_ = inW.Close()
		select {
		case err := <-r.done:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Logf("RunConsole: %v", err)
			}
		case <-time.After(15 * time.Second):
			t.Error("RunConsole did not return")
		}
	})
	return r
}

func (r *runConsoleRig) waitOut(t *testing.T, want string) {
	t.Helper()
	streamtest.WaitFor(t, "output "+want, func() bool { return strings.Contains(r.out.String(), want) })
}

// running waits for the agent to run under the host's loop (its
// terminal.attached is the loop's first event).
func (r *runConsoleRig) running(t *testing.T) {
	t.Helper()
	streamtest.WaitFor(t, "the host's loop", func() bool {
		return r.driver.startCount() == 1 && slices.Contains(r.console.HostEvents(consoleID), "terminal.attached")
	})
}

func (r *runConsoleRig) typeLine(t *testing.T, s string) {
	t.Helper()
	if _, err := io.WriteString(r.in, s+"\n"); err != nil {
		t.Fatal(err)
	}
}

// An entire-api without the console routes refuses the console before
// the agent starts.
func TestRunConsoleOldServerRefused(t *testing.T) {
	dir := streamtest.Checkout(t)
	_, api := streamtest.NewConsole(t, streamtest.ConsoleOptions{Old: true})
	streamtest.LiveEnv(t, dir, "", api, t.TempDir())
	project, err := ResolveCheckout(t.Context(), ".")
	if err != nil {
		t.Fatal(err)
	}
	d := newFakeDriver()
	err = RunConsole(t.Context(), ConsoleConfig{Project: project, Status: NewStatus(io.Discard, "Claude", "claude", ""), Agent: "Claude",
		Program: "claude", SessionID: consoleID, Driver: d, Machine: "devbox", In: strings.NewReader(""), Out: io.Discard})
	if !errors.Is(err, livestream.ErrConsoleUnsupported) || d.startCount() != 0 {
		t.Fatalf("RunConsole = %v (starts %d): want refused before the agent starts", err, d.startCount())
	}
}

func TestRunConsoleSecondHostRefused(t *testing.T) {
	dir := streamtest.Checkout(t)
	console, api := streamtest.NewConsole(t, streamtest.ConsoleOptions{})
	console.SetOtherHost(consoleID, "01OTHERHOST", "laptop-2")
	streamtest.LiveEnv(t, dir, "", api, t.TempDir())
	project, err := ResolveCheckout(t.Context(), ".")
	if err != nil {
		t.Fatal(err)
	}
	out := &syncWriter{w: &bytes.Buffer{}}
	d := newFakeDriver()
	err = RunConsole(t.Context(), ConsoleConfig{Project: project, Status: NewStatus(out, "Claude", "claude", ""), Agent: "Claude",
		Program: "claude", SessionID: consoleID, Driver: d, Machine: "devbox", In: strings.NewReader(""), Out: out})
	// Refused with the catalogue's message only: an exit status, which
	// entire stream doesn't print again.
	if code, ok := errors.AsType[*ExitCodeError](err); !ok || code.Code != 1 || d.startCount() != 0 {
		t.Fatalf("RunConsole = %v, agent started %d times: want refused (exit 1) before it starts", err, d.startCount())
	}
	want := "✗ This session is already running on laptop-2\n  → Run entire stream claude:" + consoleID + " there to attach; entire stream list --live shows where\n"
	if !strings.Contains(out.String(), want) {
		t.Fatalf("output\n%s\nwant\n%s", out.String(), want)
	}
}

func TestRunConsoleLoginExpiredThenRecovers(t *testing.T) {
	r := startConsole(t, nil)
	streamtest.WaitFor(t, "connected", func() bool { return r.console.Connected(consoleID) })
	r.console.SetUnauthorized(true)
	r.console.Drop(consoleID)
	r.waitOut(t, "✗ Entire login expired. Your session keeps running here, but the web can't see or control it\n  → Run entire login in any terminal; it resumes by itself\n")
	r.typeLine(t, "still here")
	streamtest.WaitFor(t, "the prompt", func() bool { p, _, _ := r.driver.got(); return len(p) == 1 })
	r.console.SetUnauthorized(false)
	r.waitOut(t, "· Entire login works again; the web can see and control this session\n")
	streamtest.WaitFor(t, "reconnected", func() bool { return r.console.Connected(consoleID) })
}

func TestRunConsoleNetworkMessages(t *testing.T) {
	networkLong = 100 * time.Millisecond
	heartbeat = 20 * time.Millisecond
	t.Cleanup(func() { networkLong, heartbeat = 2*time.Minute, 15*time.Second })
	r := startConsole(t, nil)
	streamtest.WaitFor(t, "connected", func() bool { return r.console.Connected(consoleID) })
	r.console.SetDown(true) // the model answers 503 on the channel
	r.console.Drop(consoleID)
	r.waitOut(t, "· Reconnecting to Entire… (your session keeps running here)\n")
	r.waitOut(t, "· Still reconnecting: check your connection; nothing is lost, it resumes where it left off\n")
	r.console.SetDown(false)
	r.waitOut(t, "· Reconnected to Entire\n")
}

// An agent that fails is a failure, sent to the page, and the session
// ends with its exit status: it resumes with the
// command the failure names.
func TestRunConsoleAgentCrashEnds(t *testing.T) {
	r := startConsole(t, nil)
	r.running(t)
	streamtest.WaitFor(t, "connected", func() bool { return r.console.Connected(consoleID) })
	r.driver.crash(AgentExit{Code: 1, LastLine: "Error: API key revoked"})
	r.waitOut(t, "✗ Claude stopped: Error: API key revoked\n  → Run entire stream claude:"+consoleID+" in "+r.repo+" on devbox\n")
	select {
	case err := <-r.done:
		r.done <- err // for the cleanup
		if code, ok := errors.AsType[*ExitCodeError](err); !ok || code.Code != 1 {
			t.Fatalf("RunConsole = %v, want claude's exit status 1", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the session did not end")
	}
	var failure struct {
		Kind   string            `json:"kind"`
		Values map[string]string `json:"values"`
	}
	if err := json.Unmarshal(r.console.EventBody(consoleID, "failure"), &failure); err != nil {
		t.Fatal(err)
	}
	if failure.Kind != "claude_exited" || failure.Values["lastErrorLine"] != "" || failure.Values["sessionId"] != consoleID {
		t.Fatalf("failure %+v", failure)
	}
}

func TestRunConsoleWebEndEnds(t *testing.T) {
	r := startConsole(t, nil)
	streamtest.WaitFor(t, "connected", func() bool { return r.console.Connected(consoleID) })
	r.console.WebEnd(consoleID)
	select {
	case err := <-r.done:
		r.done <- err // for the cleanup
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a web end did not end the session")
	}
	var st struct {
		Phase string `json:"phase"`
	}
	if err := json.Unmarshal(r.console.LastState(consoleID), &st); err != nil {
		t.Fatal(err)
	}
	if st.Phase != "ended" || !slices.Contains(r.console.Events(consoleID), "terminal.detached") {
		t.Fatalf("state %+v, events %v", st, r.console.Events(consoleID))
	}
}

func TestRunConsoleWarnsWhenPermissionsAreSkipped(t *testing.T) {
	r := startConsole(t, func(c *ConsoleConfig) { c.SkipsPermissions = true })
	r.waitOut(t, "· Web control is on and permissions are skipped: anything typed on entire.com runs without asking\n")
}

func TestRunConsoleNotOnboarded(t *testing.T) {
	dir := streamtest.Checkout(t)
	if out, err := exec.CommandContext(t.Context(), "git", "-C", dir, "remote", "add", "origin", "https://github.com/acme/widgets.git").CombinedOutput(); err != nil {
		t.Fatalf("%s %v", out, err)
	}
	_, api := streamtest.NewConsole(t, streamtest.ConsoleOptions{})
	streamtest.LiveEnv(t, dir, "", api, t.TempDir())
	t.Setenv("ENTIRE_STREAM_REPO_ID", "") // resolve through `entire repo view`
	notOnboarded := streamtest.Script(t, "entire", `case "$*" in *token*) echo tok;; *repo*) echo "no repo matching this checkout" >&2; exit 1;; esac`+"\n")
	t.Setenv("PATH", filepath.Dir(notOnboarded)+string(os.PathListSeparator)+os.Getenv("PATH"))
	project, err := ResolveCheckout(t.Context(), ".")
	if err != nil {
		t.Fatal(err)
	}
	out := &syncWriter{w: &bytes.Buffer{}}
	d := newFakeDriver()
	err = RunConsole(t.Context(), ConsoleConfig{Project: project, Status: NewStatus(out, "Claude", "claude", ""), Agent: "Claude",
		Program: "claude", SessionID: consoleID, Driver: d, In: strings.NewReader(""), Out: out})
	if !errors.Is(err, entireapi.ErrRepoNotOnboarded) || d.startCount() != 0 {
		t.Fatalf("RunConsole = %v (starts %d)", err, d.startCount())
	}
	want := "✗ This repo isn't on Entire yet\n  → Run entire repo mirror add /gh/acme/widgets, then check it with entire repo view --json (https://docs.entire.com)\n"
	if !strings.Contains(out.String(), want) {
		t.Fatalf("output\n%s\nwant\n%s", out.String(), want)
	}
}

// An agent that fails to start leaves the console state not running: the
// next host doesn't take it for a crashed one.
func TestRunConsoleStartFailureIsNotRunning(t *testing.T) {
	dir := streamtest.Checkout(t)
	_, api := streamtest.NewConsole(t, streamtest.ConsoleOptions{})
	streamtest.LiveEnv(t, dir, "", api, t.TempDir())
	project, err := ResolveCheckout(t.Context(), ".")
	if err != nil {
		t.Fatal(err)
	}
	d := newFakeDriver()
	d.startErr = errors.New("no such file")
	err = RunConsole(t.Context(), ConsoleConfig{Project: project, Status: NewStatus(io.Discard, "Claude", "claude", ""), Agent: "Claude",
		Program: "claude", SessionID: consoleID, Driver: d, Machine: "devbox", In: strings.NewReader(""), Out: io.Discard})
	if err == nil {
		t.Fatal("no error")
	}
	if st, err := readConsoleState(project.Repo, consoleID); err != nil || st.Running {
		t.Fatalf("state %+v %v, want not running", st, err)
	}
}

// A restart whose new live stream fails to start leaves the console able
// to end: finish (and a later login's restart) don't wait for a follow
// that no longer runs.
func TestFailedLoginRestartStillFinishes(t *testing.T) {
	dir := streamtest.Checkout(t)
	_, api := streamtest.NewConsole(t, streamtest.ConsoleOptions{})
	streamtest.LiveEnv(t, dir, "", api, t.TempDir())
	project, err := ResolveCheckout(t.Context(), ".")
	if err != nil {
		t.Fatal(err)
	}
	status := NewStatus(io.Discard, "Claude", "claude", "")
	s, err := StartStreaming(t.Context(), Options{}, project, consoleID, status, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { s.Client.Close() }()
	cfg := ConsoleConfig{Project: project, Status: status, Agent: "Claude", Program: "claude", SessionID: consoleID,
		Follow: func(ctx context.Context, _ string, _ *LinkStarter, end <-chan struct{}) error {
			select {
			case <-ctx.Done():
			case <-end:
			}
			return nil
		}}
	h := newHost(t.Context(), cfg, s.Client)
	defer h.cancel()
	f := &following{c: cfg, h: h, s: s, id: consoleID}
	f.start(t.Context())
	f.cause = func() error { return livestream.ErrUnauthorized } // the client stopped at a 401
	// The new live stream can't start: its context is already over.
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	done := make(chan struct{})
	go func() {
		f.restart(ended)
		f.restart(ended) // the login came back again
		f.finish()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the console hangs after a failed restart")
	}
}

// A host whose previous one crashed (its state says running, its process
// is gone) comes online saying it restarted: host.online's after.
func TestRunConsoleAfterACrashSaysRestart(t *testing.T) {
	dir := streamtest.Checkout(t)
	gone := exec.CommandContext(t.Context(), "git", "--version")
	if err := gone.Run(); err != nil {
		t.Fatal(err)
	}
	streamtest.AppendTo(t, filepath.Join(dir, ".entire/tmp/console", consoleID+".json"),
		fmt.Sprintf(`{"lastSeq":0,"pid":%d,"machine":"devbox","running":true}`, gone.ProcessState.Pid()))
	r := startConsoleIn(t, dir, nil)
	r.running(t)
	streamtest.WaitFor(t, "host.online", func() bool { return r.console.EventBody(consoleID, "host.online") != nil })
	if b := string(r.console.EventBody(consoleID, "host.online")); !strings.Contains(b, `"after":"restart"`) {
		t.Fatalf("host.online %s, want after restart", b)
	}
}
