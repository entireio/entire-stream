//go:build unix

package claude

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// ownID is the session the fake Claude runs.
const ownID = "6c1f3a52-0d4e-4c8b-9a21-5b7e2f9d3c10"

// ownEnv is a checkout with a Claude transcript of ownID (lines 1 to 3)
// and an ingest: what a Claude asked to stream its session runs in.
type ownEnv struct {
	dir, home, transcript string
	in                    *streamtest.Ingest
}

func newOwnEnv(t *testing.T) ownEnv {
	t.Helper()
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	in, api := streamtest.NewIngest(t)
	home := filepath.Join(t.TempDir(), "claude-home")
	// A run that wrongly launches claude launches this one, never the
	// developer's own.
	fake := streamtest.Script(t, claudeBinName, "echo fake claude launched\nexit 3\n")
	streamtest.LiveEnv(t, dir, fake, api, home)
	store := filepath.Join(home, "projects", streamtest.ClaudeProjectDir(repo))
	if err := os.MkdirAll(store, 0o700); err != nil {
		t.Fatal(err)
	}
	e := ownEnv{dir: repo, home: home, transcript: filepath.Join(store, ownID+".jsonl"), in: in}
	streamtest.AppendTo(t, e.transcript, streamtest.ClaudeLine(repo, ownID, 1), streamtest.ClaudeLine(repo, ownID, 2), streamtest.ClaudeLine(repo, ownID, 3))
	t.Setenv(mainEnv, "1")
	t.Setenv(claudeCodeEnv, "1")
	t.Setenv(claudeIDEnv, ownID)
	return e
}

// claudeWindow is a fake Claude window (a script named claude) that runs
// `entire stream claude args...` as Claude's shell tool would, writes its
// output and exit code to out and code, then stays open until killed.
type claudeWindow struct {
	cmd       *exec.Cmd
	out, code string
}

func openClaudeWindow(t *testing.T, args ...string) *claudeWindow {
	t.Helper()
	return openWindow(t, claudeBinName, args...)
}

// openWindow is a window like openClaudeWindow's, of the agent program
// name.
func openWindow(t *testing.T, name string, args ...string) *claudeWindow {
	t.Helper()
	base := t.TempDir()
	w := &claudeWindow{out: filepath.Join(base, "out"), code: filepath.Join(base, "code")}
	script := streamtest.Script(t, name, `"$BIN" claude "$@" > '`+w.out+`' 2>&1
echo $? > '`+w.code+`'
exec sleep 600
`)
	w.cmd = exec.CommandContext(t.Context(), script, args...)
	w.cmd.Env = append(os.Environ(), "BIN="+os.Args[0])
	if err := w.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.quit)
	return w
}

// result waits for the command the window ran and returns its output and
// exit code.
func (w *claudeWindow) result(t *testing.T) (string, string) {
	t.Helper()
	streamtest.WaitFor(t, "the command Claude ran to return", func() bool {
		_, err := os.Stat(w.code)
		return err == nil
	})
	out, _ := os.ReadFile(w.out)   //nolint:errcheck // empty when missing
	code, _ := os.ReadFile(w.code) //nolint:errcheck // as above
	return string(out), strings.TrimSpace(string(code))
}

// quit closes the window: killed and reaped (an unreaped process still
// reads as running).
func (w *claudeWindow) quit() {
	_ = w.cmd.Process.Kill() //nolint:errcheck // it may have exited
	_ = w.cmd.Wait()         //nolint:errcheck // killed
}

// Claude, asked to stream its session, runs `entire stream claude`: the
// command returns at once with the link, the session's transcript so far
// is streamed, then what follows, and quitting Claude closes it.
func TestClaudeRunByClaudeStreamsItsOwnSession(t *testing.T) {
	e := newOwnEnv(t)
	w := openClaudeWindow(t)
	out, code := w.result(t)
	if code != "0" || !strings.HasPrefix(out, "Streaming this Claude session ("+ownID+") to Entire: live: session "+ownID+" at ") || !strings.HasSuffix(out, "It closes when claude quits.\n") {
		t.Fatalf("exit %s, printed %q", code, out)
	}
	streamtest.WaitFor(t, "the transcript so far", func() bool { return len(e.in.Events(ownID)) >= 4 }) // open + 3 lines
	streamtest.AppendTo(t, e.transcript, streamtest.ClaudeLine(e.dir, ownID, 4))
	streamtest.WaitFor(t, "the line written after", func() bool { return len(e.in.Events(ownID)) >= 5 })
	if got := e.in.Stored(ownID); got[0] != streamtest.KindOpen || got[len(got)-1] == streamtest.KindClose {
		t.Fatalf("stored %v before Claude quit", got)
	}
	w.quit()
	streamtest.WaitFor(t, "the session's close", func() bool {
		got := e.in.Stored(ownID)
		return len(got) > 0 && got[len(got)-1] == streamtest.KindClose
	})
	streamtest.WaitFor(t, "the background run to end", func() bool {
		_, streamed := agentrun.StreamedBy(e.dir, ownID)
		return !streamed
	})
	logs := streamtest.StatusLogs(t, e.dir)
	if !strings.Contains(logs, "which asked; it closes when that process exits") || !strings.Contains(logs, "exited: closing the session") {
		t.Errorf("status log:\n%s", logs)
	}
}

// Asked again while the session streams, it says so and starts nothing.
func TestClaudeRunByClaudeTwiceSaysItIsStreaming(t *testing.T) {
	e := newOwnEnv(t)
	w := openClaudeWindow(t)
	if out, code := w.result(t); code != "0" {
		t.Fatalf("first: exit %s, printed %q", code, out)
	}
	again := openClaudeWindow(t)
	out, code := again.result(t)
	if code != "0" || !strings.HasPrefix(out, "This Claude session ("+ownID+") is already streaming to Entire (entire stream claude (asked by Claude), pid ") {
		t.Fatalf("second: exit %s, printed %q", code, out)
	}
	time.Sleep(500 * time.Millisecond)
	if ids := e.in.StreamIDs(ownID); len(ids) != 1 {
		t.Fatalf("streams %v, want one", ids)
	}
}

// With claude arguments, `entire stream claude` run by Claude launches
// claude as ever (not the session it runs in).
func TestClaudeRunByClaudeWithArgumentsLaunches(t *testing.T) {
	newOwnEnv(t)
	o, err := parseClaudeFlags([]string{"--", "-p", "hi"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := ownSession(t.Context(), o, os.Getenv); ok || err != nil {
		t.Fatal("a run with claude arguments was taken for Claude's own session")
	}
}

// Without the session's ID, it refuses, naming what is missing.
func TestClaudeRunByClaudeWithoutSessionID(t *testing.T) {
	e := newOwnEnv(t)
	t.Setenv(claudeIDEnv, "")
	w := openClaudeWindow(t)
	out, code := w.result(t)
	if code != "1" || !strings.Contains(out, claudeIDEnv) {
		t.Fatalf("exit %s, printed %q", code, out)
	}
	if ids := e.in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}

// --context reaches the background run: the entire it asks for the token
// is given that login.
func TestClaudeRunByClaudeKeepsItsContext(t *testing.T) {
	e := newOwnEnv(t)
	asked := filepath.Join(t.TempDir(), "asked")
	entire := streamtest.Script(t, "entire", `echo "$*" >> '`+asked+`'
for a in "$@"; do [ "$a" = token ] && { echo tok-SECRET-123; exit 0; }; done; exit 2
`)
	t.Setenv("PATH", filepath.Dir(entire)+string(os.PathListSeparator)+os.Getenv("PATH"))
	w := openClaudeWindow(t, "--context", "work")
	if out, code := w.result(t); code != "0" {
		t.Fatalf("exit %s, printed %q", code, out)
	}
	streamtest.WaitFor(t, "the stream", func() bool { return len(e.in.Events(ownID)) >= 4 })
	got, err := os.ReadFile(asked)
	if err != nil || !strings.Contains(string(got), "--context work") {
		t.Fatalf("entire was asked %q (%v), want --context work", got, err)
	}
}

// Claude in Pi, taking itself for Claude Code, runs `entire stream claude`:
// refused, naming Pi's command, and no claude is launched in Pi's tool.
func TestClaudeRunByAnotherAgentIsRefused(t *testing.T) {
	e := newOwnEnv(t)
	t.Setenv(claudeCodeEnv, "")
	t.Setenv(claudeIDEnv, "")
	t.Setenv("PI_CODING_AGENT", "true")
	w := openWindow(t, "pi")
	out, code := w.result(t)
	if code != "1" || !strings.Contains(out, "`entire stream claude` is run by Pi: to stream this Pi session, run `entire stream pi`") {
		t.Fatalf("exit %s, printed %q", code, out)
	}
	if ids := e.in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}

// Claude runs `entire stream claude` through an Entire CLI that drops its
// markers (before cli#3284): refused, saying to update the CLI, and no
// claude is launched in Claude's tool.
func TestClaudeRunByClaudeThroughAnOlderCLIIsRefused(t *testing.T) {
	e := newOwnEnv(t)
	t.Setenv(claudeCodeEnv, "")
	t.Setenv(claudeIDEnv, "")
	t.Setenv("ENTIRE_CLI_VERSION", "0.13.6")
	w := openClaudeWindow(t)
	out, code := w.result(t)
	if code != "1" || !strings.Contains(out, "this Entire CLI (0.13.6) doesn't pass on which session: update the Entire CLI") {
		t.Fatalf("exit %s, printed %q", code, out)
	}
	if ids := e.in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}
