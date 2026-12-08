//go:build unix

package pi

import (
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/creack/pty"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// piRunningCall is the entry Pi saves for its bash call running
// `entire stream pi`, before it runs it.
const piRunningCall = `{"type":"message","id":"a1","parentId":null,"timestamp":"2026-10-23T10:00:02.000Z","message":{"role":"assistant","content":[{"type":"toolCall","id":"c1","name":"bash","arguments":{"command":"entire stream pi"}}]}}`

// piWindow is a fake Pi (a script named pi) that runs `entire stream pi`
// as its bash tool would, writes its output and exit code, then stays open
// until killed.
type piWindow struct {
	cmd       *exec.Cmd
	out, code string
}

func openPiWindow(t *testing.T) *piWindow {
	t.Helper()
	return openPiWindowIn(t, "")
}

// openPiWindowIn is openPiWindow working in dir ("": this test's folder).
func openPiWindowIn(t *testing.T, dir string) *piWindow {
	t.Helper()
	return openPiWindowAs(t, dir, true)
}

// openPiWindowAs is openPiWindowIn on a terminal of its own, as pi someone
// types into runs, or, without terminal, with none (in a session of its
// own), as a script or another program runs pi (-p, --mode rpc).
func openPiWindowAs(t *testing.T, dir string, terminal bool) *piWindow {
	t.Helper()
	base := t.TempDir()
	w := &piWindow{out: filepath.Join(base, "out"), code: filepath.Join(base, "code")}
	script := streamtest.Script(t, piBinName, `"$BIN" pi > '`+w.out+`' 2>&1
echo $? > '`+w.code+`'
while :; do sleep 1; done # stays open as the agent's program (exec would make its pid another program's)
`)
	w.cmd = exec.CommandContext(t.Context(), script)
	w.cmd.Dir = dir
	w.cmd.Env = append(os.Environ(), "BIN="+os.Args[0])
	if terminal {
		tty, err := pty.Start(w.cmd)
		if err != nil {
			t.Fatal(err)
		}
		go func() { _, _ = io.Copy(io.Discard, tty) }() //nolint:errcheck // until the window's end closes it
		t.Cleanup(func() { _ = tty.Close() })
	} else {
		w.cmd.SysProcAttr = noTerminal
		if err := w.cmd.Start(); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(w.quit)
	return w
}

func (w *piWindow) result(t *testing.T) (string, string) {
	t.Helper()
	streamtest.WaitFor(t, "the command Pi ran to return", func() bool {
		code, err := os.ReadFile(w.code) // written by `echo $? >`: there once it holds the code
		return err == nil && strings.TrimSpace(string(code)) != ""
	})
	out, _ := os.ReadFile(w.out)   //nolint:errcheck // empty when missing
	code, _ := os.ReadFile(w.code) //nolint:errcheck // as above
	return string(out), strings.TrimSpace(string(code))
}

// quit closes the window: killed and reaped.
func (w *piWindow) quit() {
	_ = w.cmd.Process.Kill() //nolint:errcheck // it may have exited
	_ = w.cmd.Wait()         //nolint:errcheck // killed
}

// ownPiEnv is a checkout whose Pi session is running `entire stream pi`
// (its bash call saved, not answered), an ingest, and Pi's marker set.
func ownPiEnv(t *testing.T) (repo, file string, in *streamtest.Ingest) {
	t.Helper()
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	in, api := streamtest.NewIngest(t)
	streamtest.LiveEnv(t, dir, "", api, filepath.Join(t.TempDir(), "claude-home"))
	streamtest.ViaLogin(t) // an agent's own session takes no target override
	streamtest.OptIn(t, dir)
	home := filepath.Join(t.TempDir(), "pi-home")
	t.Setenv(streamtest.PiHomeEnv, home)
	t.Setenv(piSessionDirEnv, "")
	file = streamtest.WritePiSession(t, home, repo)
	streamtest.AppendTo(t, file, piRunningCall+"\n")
	t.Setenv(mainEnv, "1")
	t.Setenv(piAgentEnv, "true")
	return repo, file, in
}

// noTerminal starts a process in a session of its own: no controlling
// terminal, as a script or another program runs pi, even when the tests
// run in one.
var noTerminal = &syscall.SysProcAttr{Setsid: true}

// Pi, asked to stream its session, runs `entire stream pi`: its session
// (the one running that command) is streamed from its start, and quitting
// Pi closes it.
func TestPiRunByPiStreamsItsOwnSession(t *testing.T) {
	repo, file, in := ownPiEnv(t)
	w := openPiWindow(t)
	out, code := w.result(t)
	if code != "0" || !strings.HasPrefix(out, "Streaming this Pi session ("+streamtest.FakePiID+") to Entire: live: session "+streamtest.FakePiID) {
		t.Fatalf("exit %s, printed %q", code, out)
	}
	streamtest.WaitFor(t, "the session so far", func() bool { return len(in.Events(streamtest.FakePiID)) >= 2 })
	streamtest.AppendTo(t, file, `{"type":"message","id":"r1","parentId":"a1","timestamp":"2026-10-23T10:00:03.000Z","message":{"role":"toolResult","toolCallId":"c1","toolName":"bash","content":[{"type":"text","text":"streaming"}],"isError":false}}`+"\n")
	before := len(in.Events(streamtest.FakePiID))
	streamtest.WaitFor(t, "the entry written after", func() bool { return len(in.Events(streamtest.FakePiID)) > before })
	w.quit()
	streamtest.WaitFor(t, "the session's close", func() bool {
		got := in.Stored(streamtest.FakePiID)
		return len(got) > 0 && got[len(got)-1] == streamtest.KindClose
	})
	streamtest.WaitFor(t, "the background run to end", func() bool {
		_, streamed := agentrun.StreamedBy(repo, streamtest.FakePiID)
		return !streamed
	})
}

// No session running the command (its call answered already): refused.
func TestPiRunByPiWithNoSessionRunningIt(t *testing.T) {
	_, file, in := ownPiEnv(t)
	streamtest.AppendTo(t, file, answeredCall+"\n")
	w := openPiWindow(t)
	out, code := w.result(t)
	if code != "1" || !strings.Contains(out, "the Pi session this runs in") {
		t.Fatalf("exit %s, printed %q", code, out)
	}
	if ids := in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}

// answeredCall is Pi's tool result for the call piRunningCall makes.
const answeredCall = `{"type":"message","id":"r1","message":{"role":"toolResult","toolCallId":"c1","content":[]}}`

// Newer Pi names the session (PI_SESSION_ID): that one streams, with no
// guess from its saved calls (here none is unanswered).
func TestPiRunByPiTakesTheSessionPiNames(t *testing.T) {
	_, file, in := ownPiEnv(t)
	streamtest.AppendTo(t, file, answeredCall+"\n")
	t.Setenv(piSessionEnv, streamtest.FakePiID)
	out, code := openPiWindow(t).result(t)
	if code != "0" || !strings.HasPrefix(out, "Streaming this Pi session ("+streamtest.FakePiID+")") {
		t.Fatalf("exit %s, printed %q", code, out)
	}
	streamtest.WaitFor(t, "the session", func() bool { return len(in.Events(streamtest.FakePiID)) >= 2 })
}

// The session found must be the window's: a pi working in another folder
// than the session ran in isn't its window, so it is refused rather than
// streaming a session another Pi runs.
func TestPiRunByPiInAnotherFolderIsRefused(t *testing.T) {
	repo, _, in := ownPiEnv(t)
	sub := filepath.Join(repo, "sub")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	out, code := openPiWindowIn(t, sub).result(t)
	if code != "1" || !strings.Contains(out, "but the pi this command runs under works in") {
		t.Fatalf("exit %s, printed %q", code, out)
	}
	if ids := in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}

// The folder check holds for the session Pi names too: a pi working in
// another folder than PI_SESSION_ID's session ran in is refused.
func TestPiRunByPiNamingASessionOfAnotherFolderIsRefused(t *testing.T) {
	repo, file, in := ownPiEnv(t)
	streamtest.AppendTo(t, file, answeredCall+"\n")
	t.Setenv(piSessionEnv, streamtest.FakePiID)
	sub := filepath.Join(repo, "sub")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	out, code := openPiWindowIn(t, sub).result(t)
	if code != "1" || !strings.Contains(out, "but the pi this command runs under works in") {
		t.Fatalf("exit %s, printed %q", code, out)
	}
	if ids := in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}

// The background run's path taken directly, ENTIRE_STREAM_OWN set by hand
// (as a prompt injection could have the agent do), is refused in a clone
// that didn't opt in, and nothing streams.
func TestPiHandOffSetByHandInACloneThatDidntOptIn(t *testing.T) {
	repo, _, in := ownPiEnv(t)
	if out, err := exec.CommandContext(t.Context(), "git", "-C", repo, "config", "--local", "--unset", agentrun.OptInKey).CombinedOutput(); err != nil {
		t.Fatalf("unset: %v\n%s", err, out)
	}
	started, err := agentrun.ProcessStart(t.Context(), os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("ENTIRE_STREAM_OWN", strconv.Itoa(os.Getpid())+":"+strconv.FormatInt(started, 10)+":"+streamtest.FakePiID)
	out, code := openPiWindow(t).result(t)
	if code != "1" || !strings.Contains(out, "only in a clone you opted in") {
		t.Fatalf("exit %s, printed %q", code, out)
	}
	if ids := in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}

// A pi nobody types into (no terminal: run by a script or another program,
// as pi -p or --mode rpc are) asked to stream its session is refused, and
// nothing streams: an injected ask would otherwise stream with nobody there
// to see the link.
func TestPiRunUnattendedIsRefused(t *testing.T) {
	_, _, in := ownPiEnv(t)
	out, code := openPiWindowAs(t, "", false).result(t)
	if code != "1" || !strings.Contains(out, "this one runs unattended") {
		t.Fatalf("exit %s, printed %q", code, out)
	}
	if ids := in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}

// A hand-off set by hand in a clone that opted in is checked again by the
// background run: one naming a pi with no terminal, or a process that
// isn't pi at all, is refused, and nothing streams.
func TestPiHandOffSetByHandNamingNoWindowIsRefused(t *testing.T) {
	_, _, in := ownPiEnv(t)
	printing := exec.CommandContext(t.Context(), streamtest.Script(t, piBinName, "while :; do sleep 1; done\n"), "-p", "hi")
	printing.SysProcAttr = noTerminal
	if err := printing.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = printing.Process.Kill(); _ = printing.Wait() }) //nolint:errcheck // killed
	for _, c := range []struct {
		pid  int
		want string
	}{{printing.Process.Pid, "this one runs unattended"}, {os.Getpid(), "isn't pi"}} {
		started, err := agentrun.ProcessStart(t.Context(), c.pid)
		if err != nil {
			t.Fatal(err)
		}
		t.Setenv("ENTIRE_STREAM_OWN", strconv.Itoa(c.pid)+":"+strconv.FormatInt(started, 10)+":"+streamtest.FakePiID)
		out, code := openPiWindow(t).result(t)
		if code != "1" || !strings.Contains(out, c.want) {
			t.Fatalf("%s: exit %s, printed %q", c.want, code, out)
		}
	}
	if ids := in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}
