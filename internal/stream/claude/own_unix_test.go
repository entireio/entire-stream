//go:build unix

package claude

import (
	"crypto/rand"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

func TestRunsClaudeDesktop(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("Mac desktop worker")
	}
	home := t.TempDir()
	t.Setenv("HOME", home)
	exe := filepath.Join(home, "Library/Application Support/Claude/claude-code/2.1.309/build/claude.app/Contents/MacOS/claude")
	if !runsClaude(exe + " --output-format stream-json") {
		t.Fatal("missed desktop worker")
	}
	fixed := filepath.Join(home, "Library/Application Support/Claude/claude-code-fixed/a/claude.app/Contents/MacOS/claude")
	if !runsClaude(fixed+" --output-format stream-json") || runsClaude(fixed+"-helper") || runsClaude("echo "+fixed) {
		t.Fatal("incorrect fixed-slot desktop worker detection")
	}
	if runsClaude("echo "+exe) || runsClaude(exe+"-helper") {
		t.Fatal("matched a different process")
	}
}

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
	streamtest.ViaLogin(t) // an agent's own session takes no target override
	streamtest.OptIn(t, dir)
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
	return openWindowRecorded(t, interactiveRecord(ownID), args...)
}

// interactiveRecord is Claude's record of a window someone types into,
// running session id.
func interactiveRecord(id string) string {
	return `{"sessionId":"` + id + `","kind":"interactive","entrypoint":"cli"}`
}

// openWindowRecorded is a fake Claude window whose record (sessions/<pid>.json
// under Claude's home, body record; "" for none) is written before it runs
// `entire stream claude args...`, as a real Claude's is from its start.
func openWindowRecorded(t *testing.T, record string, args ...string) *claudeWindow {
	t.Helper()
	return openWindowWithWorker(t, "", record, args...)
}

func openWindowWithWorker(t *testing.T, worker, record string, args ...string) *claudeWindow {
	t.Helper()
	base := t.TempDir()
	w := &claudeWindow{out: filepath.Join(base, "out"), code: filepath.Join(base, "code")}
	recorded := filepath.Join(base, "recorded")
	script := streamtest.Script(t, claudeBinName, `until [ -e '`+recorded+`' ]; do sleep 0.05; done
[ -n "$HANDOFF" ] && export ENTIRE_STREAM_OWN="$$:$(cat '`+recorded+`'):$HANDOFF" # a hand-off set by hand (a prompt injection's), with the window's start
"$BIN" claude "$@" > '`+w.out+`' 2>&1
echo $? > '`+w.code+`'
while :; do sleep 1; done # stays open as the agent's program (exec would make its pid another program's)
`)
	if worker != "" {
		args = append([]string{script}, args...)
		script = worker
	}
	w.cmd = exec.CommandContext(t.Context(), script, args...)
	w.cmd.Env = append(os.Environ(), "BIN="+os.Args[0])
	if err := w.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.quit)
	if record != "" {
		sessions := filepath.Join(os.Getenv(streamtest.ClaudeHomeEnv), "sessions")
		if err := os.MkdirAll(sessions, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sessions, strconv.Itoa(w.cmd.Process.Pid)+".json"), []byte(record), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	started, err := agentrun.ProcessStart(t.Context(), w.cmd.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(recorded, []byte(strconv.FormatInt(started, 10)), 0o600); err != nil {
		t.Fatal(err)
	}
	return w
}

// result waits for the command the window ran and returns its output and
// exit code.
func (w *claudeWindow) result(t *testing.T) (string, string) {
	t.Helper()
	streamtest.WaitFor(t, "the command Claude ran to return", func() bool {
		code, err := os.ReadFile(w.code) // written by `echo $? >`: there once it holds the code
		return err == nil && strings.TrimSpace(string(code)) != ""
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
	if code != "0" || !strings.Contains(out, "/stream-approvals/") {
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
func TestClaudeAttachWaitsForApproval(t *testing.T) {
	for _, decision := range []string{"declined", "approved"} {
		t.Run(decision, func(t *testing.T) {
			e := newOwnEnv(t)
			e.in.SetApproval("pending")
			w := openClaudeWindow(t)
			if out, code := w.result(t); code != "0" || !strings.Contains(out, "/stream-approvals/") {
				t.Fatalf("%s: %s", code, out)
			}
			if len(e.in.IDs()) != 0 {
				t.Fatal("uploaded while pending")
			}
			e.in.SetApproval(decision)
			if decision == "approved" {
				streamtest.WaitFor(t, "approved upload", func() bool { return len(e.in.Events(ownID)) >= 4 })
				return
			}
			streamtest.WaitFor(t, "worker to release declined session", func() bool { _, held := agentrun.StreamedBy(e.dir, ownID); return !held })
			if len(e.in.IDs()) != 0 {
				t.Fatal("uploaded declined session")
			}
			if logs := streamtest.StatusLogs(t, e.dir); !strings.Contains(logs, "stream sharing declined") {
				t.Errorf("missing terminal approval decision in session log: %s", logs)
			}
			e.in.SetApproval("approved")
			retry := openClaudeWindow(t)
			if out, code := retry.result(t); code != "0" || !strings.Contains(out, "/stream-approvals/") {
				t.Fatalf("retry: %s: %s", code, out)
			}
			streamtest.WaitFor(t, "fresh approval to upload after decline", func() bool { return len(e.in.Events(ownID)) >= 4 })
		})
	}
}

func TestClaudeRunByClaudeTwiceSaysItIsStreaming(t *testing.T) {
	e := newOwnEnv(t)
	w := openClaudeWindow(t)
	if out, code := w.result(t); code != "0" {
		t.Fatalf("first: exit %s, printed %q", code, out)
	}
	again := openClaudeWindow(t)
	out, code := again.result(t)
	if code != "0" || !strings.HasPrefix(out, "A stream worker already holds this Claude session ("+ownID+") (entire stream claude (asked by Claude), pid ") {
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
	login, err := exec.LookPath("entire") // the fake entire newOwnEnv put on PATH
	if err != nil {
		t.Fatal(err)
	}
	entire := streamtest.Script(t, "entire", `echo "$*" >> '`+asked+`'
exec '`+login+`' "$@"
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

// A SIGTERM stops the background run and leaves the stream open; asked
// again, the session resumes on the same stream from its last ack, with
// what was written meanwhile, and quitting Claude then closes it.
func TestClaudeRunByClaudeResumesAfterASignal(t *testing.T) {
	e := newOwnEnv(t)
	first := openClaudeWindow(t)
	if out, code := first.result(t); code != "0" {
		t.Fatalf("first: exit %s, printed %q", code, out)
	}
	streamtest.WaitFor(t, "the transcript so far", func() bool { return len(e.in.Events(ownID)) >= 4 })
	h, ok := agentrun.StreamedBy(e.dir, ownID)
	if !ok {
		t.Fatal("no background run holds the session")
	}
	if err := syscall.Kill(h.PID, syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	streamtest.WaitFor(t, "the background run to stop", func() bool {
		_, streamed := agentrun.StreamedBy(e.dir, ownID)
		return !streamed
	})
	if got := e.in.Stored(ownID); got[len(got)-1] == streamtest.KindClose {
		t.Fatalf("the signal closed the stream: %v", got)
	}
	before := len(e.in.Events(ownID))
	streamtest.AppendTo(t, e.transcript, streamtest.ClaudeLine(e.dir, ownID, 4)) // written while nothing streams

	again := openClaudeWindow(t)
	if out, code := again.result(t); code != "0" || !strings.Contains(out, "/stream-approvals/") {
		t.Fatalf("again: exit %s, printed %q", code, out)
	}
	streamtest.WaitFor(t, "the line written meanwhile", func() bool { return len(e.in.Events(ownID)) > before })
	if ids := slices.Compact(e.in.StreamIDs(ownID)); len(ids) != 1 {
		t.Fatalf("streams %v, want the one resumed", ids)
	}
	time.Sleep(500 * time.Millisecond)
	if got := len(e.in.Events(ownID)) - before; got != 1 {
		t.Fatalf("%d events after the resume, want the one line (none sent twice): %v\nlast: %s", got, e.in.Stored(ownID), e.in.Events(ownID)[len(e.in.Events(ownID))-1])
	}
	logs := streamtest.StatusLogs(t, e.dir)
	if !strings.Contains(logs, "signalled: stopped streaming, the stream stays open") {
		t.Errorf("status log:\n%s", logs)
	}
	again.quit()
	streamtest.WaitFor(t, "the session's close", func() bool {
		got := e.in.Stored(ownID)
		return len(got) > 0 && got[len(got)-1] == streamtest.KindClose
	})
	streamtest.WaitFor(t, "the background run to end", func() bool { // it writes the stream state to the end
		_, streamed := agentrun.StreamedBy(e.dir, ownID)
		return !streamed
	})
}

// Claude's record of its window decides: there must be one (Claude Code
// writes it from its start), the window must run the session the command
// was given, and be one someone types into; with a matching interactive
// record it streams as ever.
func TestClaudeRunByClaudeChecksClaudesRecordOfItsWindow(t *testing.T) {
	for _, tc := range []struct {
		name, record, want string
	}{
		{"no record", "", "doesn't record which session claude (pid "},
		{"empty session ID", interactiveRecord(""), "window record has no session ID"},
		{"another session", interactiveRecord("0d0d0d0d-0000-4000-8000-000000000000"), "runs session 0d0d0d0d-0000-4000-8000-000000000000, not " + ownID},
		{"claude -p", `{"sessionId":"` + ownID + `","kind":"interactive","entrypoint":"sdk-cli"}`, "only a Claude Code session you are typing into can stream itself"},
		{"a background agent", `{"sessionId":"` + ownID + `","kind":"bg","entrypoint":"cli"}`, "only a Claude Code session you are typing into can stream itself"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newOwnEnv(t)
			out, code := openWindowRecorded(t, tc.record).result(t)
			if code != "1" || !strings.Contains(out, tc.want) {
				t.Fatalf("exit %s, printed %q", code, out)
			}
			if ids := e.in.IDs(); len(ids) != 0 {
				t.Fatalf("streamed %v", ids)
			}
		})
	}
	t.Run("this session, typed into", func(t *testing.T) {
		e := newOwnEnv(t)
		out, code := openWindowRecorded(t, interactiveRecord(ownID)).result(t)
		if code != "0" || !strings.Contains(out, "/stream-approvals/") {
			t.Fatalf("exit %s, printed %q", code, out)
		}
		streamtest.WaitFor(t, "the stream", func() bool { return len(e.in.Events(ownID)) >= 4 })
	})
}

// In a clone that didn't opt in, Claude's ask to stream its session is
// refused, and nothing streams.
func TestClaudeRunByClaudeInACloneThatDidntOptIn(t *testing.T) {
	e := newOwnEnv(t)
	if out, err := exec.CommandContext(t.Context(), "git", "-C", e.dir, "config", "--local", "--unset", agentrun.OptInKey).CombinedOutput(); err != nil {
		t.Fatalf("unset: %v\n%s", err, out)
	}
	out, code := openClaudeWindow(t).result(t)
	if code != "1" || !strings.Contains(out, "only in a clone you opted in") {
		t.Fatalf("exit %s, printed %q", code, out)
	}
	if ids := e.in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}

// Claude runs `entire stream claude` through an Entire CLI that drops its
// marker (before cli/1913): refused, saying to update the CLI, and no
// claude is launched in Claude's tool (the fake one on PATH says if it is).
func TestClaudeRunThroughAnOlderCLIIsRefused(t *testing.T) {
	e := newOwnEnv(t)
	t.Setenv(claudeCodeEnv, "")
	t.Setenv(claudeIDEnv, "")
	t.Setenv(cliVersionEnv, "0.13.6")
	out, code := openClaudeWindow(t).result(t)
	if code != "1" || !strings.Contains(out, "this Entire CLI (0.13.6) doesn't pass on which session: update the Entire CLI") {
		t.Fatalf("exit %s, printed %q", code, out)
	}
	if ids := e.in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}

// With claude arguments, or not through the CLI, or with Claude's marker,
// nothing is refused.
func TestRefuseThroughAnOlderCLILetsTheOthersBe(t *testing.T) {
	withArgs, err := parseClaudeFlags([]string{"--", "-p", "hi"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	none, err := parseClaudeFlags(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		o   claudeOptions
		env map[string]string
	}{
		"with claude arguments": {withArgs, map[string]string{cliVersionEnv: "0.13.6"}},
		"not through the CLI":   {none, map[string]string{}},
		"with Claude's marker":  {none, map[string]string{cliVersionEnv: "0.13.7", claudeCodeEnv: "1"}},
	} {
		if err := refuseThroughAnOlderCLI(t.Context(), tc.o, func(k string) string { return tc.env[k] }); err != nil {
			t.Errorf("%s: refused: %v", name, err)
		}
	}
}

// The background run's path taken directly, ENTIRE_STREAM_OWN set by hand
// (as a prompt injection could have the agent do), skips nothing: it is
// refused in a clone that didn't opt in, and for a window Claude's record
// says isn't typed into, and nothing streams.
func TestClaudeHandOffSetByHandIsChecked(t *testing.T) {
	for _, tc := range []struct {
		name, record, want string
		optedIn            bool
	}{
		{"not opted in", interactiveRecord(ownID), "only in a clone you opted in", false},
		{"empty session ID", interactiveRecord(""), "window record has no session ID", true},
		{"unattended", `{"sessionId":"` + ownID + `","kind":"interactive","entrypoint":"sdk-cli"}`, "only a Claude Code session you are typing into", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newOwnEnv(t)
			if !tc.optedIn {
				if out, err := exec.CommandContext(t.Context(), "git", "-C", e.dir, "config", "--local", "--unset", agentrun.OptInKey).CombinedOutput(); err != nil {
					t.Fatalf("unset: %v\n%s", err, out)
				}
			}
			t.Setenv("HANDOFF", ownID)
			out, code := openWindowRecorded(t, tc.record).result(t)
			if code != "1" || !strings.Contains(out, tc.want) {
				t.Fatalf("exit %s, printed %q", code, out)
			}
			if ids := e.in.IDs(); len(ids) != 0 {
				t.Fatalf("streamed %v", ids)
			}
		})
	}
}

// Claude's /clear moves the window on to another session (its record names
// it): the stream of this one closes while Claude runs on.
func TestClaudeWindowStopsAuthorizingStream(t *testing.T) {
	for name, nextRecord := range map[string]string{
		"cleared":           interactiveRecord("0d0d0d0d-0000-4000-8000-000000000000"),
		"unreadable record": "{",
		"no session":        interactiveRecord(""),
		"unattended":        `{"sessionId":"` + ownID + `","kind":"bg","entrypoint":"cli"}`,
	} {
		t.Run(name, func(t *testing.T) {
			e := newOwnEnv(t)
			w := openClaudeWindow(t)
			if out, code := w.result(t); code != "0" {
				t.Fatalf("exit %s, printed %q", code, out)
			}
			streamtest.WaitFor(t, "the transcript so far", func() bool { return len(e.in.Events(ownID)) >= 4 })
			record := filepath.Join(e.home, "sessions", strconv.Itoa(w.cmd.Process.Pid)+".json")
			if err := os.WriteFile(record, []byte(nextRecord), 0o600); err != nil {
				t.Fatal(err)
			}
			streamtest.WaitFor(t, "the session's close", func() bool {
				got := e.in.Stored(ownID)
				return len(got) > 0 && got[len(got)-1] == streamtest.KindClose
			})
			streamtest.WaitFor(t, "the background run to end", func() bool {
				_, streamed := agentrun.StreamedBy(e.dir, ownID)
				return !streamed
			})
			if !strings.Contains(streamtest.StatusLogs(t, e.dir), "moved on to another session: closing this one") {
				t.Errorf("status log:\n%s", streamtest.StatusLogs(t, e.dir))
			}
		})
	}
}

// A stale marker (CLAUDECODE=1 left in a terminal's environment, no claude
// above the command) is a person's launch: claude is launched as ever, not
// refused.
func TestClaudeStaleMarkerLaunches(t *testing.T) {
	newOwnEnv(t) // CLAUDECODE=1 and a session ID set, a fake claude first on PATH
	// Run apart from this test's own ancestors (a developer's Claude may be
	// one): the shell exits at once, so the command's parent is init.
	out := filepath.Join(t.TempDir(), "out")
	cmd := exec.CommandContext(t.Context(), "sh", "-c", `"$1" claude > "$2" 2>&1 &`, "sh", os.Args[0], out)
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
	streamtest.WaitFor(t, "the command to finish", func() bool {
		data, _ := os.ReadFile(out) //nolint:errcheck // not yet
		return strings.Contains(string(data), "fake claude launched") || strings.Contains(string(data), "error:")
	})
	if data, _ := os.ReadFile(out); !strings.Contains(string(data), "fake claude launched") { //nolint:errcheck // read above
		t.Fatalf("not launched; printed %q", data)
	}
}

// A session Claude streams itself is redacted like every stream: a token in
// its history, and one written after the stream started, reach the server
// as REDACTED, never as written.
func TestClaudeRunByClaudeRedactsTheSession(t *testing.T) {
	e := newOwnEnv(t)
	before, after := fakeToken(t), fakeToken(t)
	streamtest.AppendTo(t, e.transcript, strings.Replace(streamtest.ClaudeLine(e.dir, ownID, 4), "message 4", "message 4 token "+before, 1))
	w := openClaudeWindow(t)
	if out, code := w.result(t); code != "0" {
		t.Fatalf("exit %s, printed %q", code, out)
	}
	streamtest.WaitFor(t, "the transcript so far", func() bool { return len(e.in.Events(ownID)) >= 5 })
	streamtest.AppendTo(t, e.transcript, strings.Replace(streamtest.ClaudeLine(e.dir, ownID, 5), "message 5", "message 5 token "+after, 1))
	streamtest.WaitFor(t, "the line written after", func() bool { return len(e.in.Events(ownID)) >= 6 })
	var sent strings.Builder
	for _, body := range e.in.Received() {
		sent.Write(body)
	}
	for _, token := range []string{before, after} {
		if strings.Contains(sent.String(), token) {
			t.Fatalf("token %s reached the server unredacted", token)
		}
	}
	if n := strings.Count(sent.String(), "REDACTED"); n < 2 {
		t.Fatalf("%d REDACTED in what was sent, want both tokens' placeholders:\n%s", n, sent.String())
	}
}

// fakeToken is a random GitHub-token-shaped string, which redaction's
// built-in rules replace.
func fakeToken(t *testing.T) string {
	t.Helper()
	const alnum = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, 36)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	for i := range b {
		b[i] = alnum[int(b[i])%len(alnum)]
	}
	return "ghp_" + string(b)
}

// An agent's own session takes no target override, not even a local
// server's (a listener on this machine would get the session and the
// token): refused before anything starts, and nothing streams.
func TestClaudeRunByClaudeRefusesATargetOverride(t *testing.T) {
	e := newOwnEnv(t)
	t.Setenv(agentrun.APIEnv, "http://127.0.0.1:9")
	out, code := openClaudeWindow(t).result(t)
	if code != "1" || !strings.Contains(out, "streams only to the server and repository the Entire CLI resolves") {
		t.Fatalf("exit %s, printed %q", code, out)
	}
	if ids := e.in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}

func TestClaudeApprovalIsolatedInOneCheckout(t *testing.T) {
	e := newOwnEnv(t)
	e.in.SetApproval("pending")
	first := openClaudeWindow(t)
	if out, code := first.result(t); code != "0" {
		t.Fatalf("first: %s", out)
	}
	const other = "51d8dceb-3cf0-4ef0-a299-cadb22d6bbce"
	t.Setenv(claudeIDEnv, other)
	streamtest.AppendTo(t, filepath.Join(filepath.Dir(e.transcript), other+".jsonl"), streamtest.ClaudeLine(e.dir, other, 1))
	second := openWindowRecorded(t, interactiveRecord(other))
	if out, code := second.result(t); code != "0" {
		t.Fatalf("second: %s", out)
	}
	if ids := e.in.IDs(); len(ids) != 0 {
		t.Fatalf("uploaded while pending: %v", ids)
	}
	e.in.SetSessionApproval(other, "declined")
	e.in.SetSessionApproval(ownID, "approved")
	streamtest.WaitFor(t, "declined worker to stop", func() bool { _, held := agentrun.StreamedBy(e.dir, other); return !held })
	streamtest.WaitFor(t, "approved history", func() bool { return len(e.in.Events(ownID)) >= 4 })
	streamtest.AppendTo(t, e.transcript, streamtest.ClaudeLine(e.dir, ownID, 4))
	streamtest.WaitFor(t, "approved live turn", func() bool { return len(e.in.Events(ownID)) >= 5 })
	if ids := e.in.IDs(); len(ids) != 1 || ids[0] != ownID {
		t.Fatalf("uploaded sessions: %v", ids)
	}
}

func TestClaudeDesktopWorkerOwnsOnlyItsRecordedSession(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("macOS Desktop worker")
	}
	e := newOwnEnv(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	worker := filepath.Join(home, "Library/Application Support/Claude/claude-code-fixed/a/claude.app/Contents/MacOS/claude")
	if err := os.MkdirAll(filepath.Dir(worker), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/bin/bash", worker); err != nil {
		t.Fatal(err)
	}
	record := strings.Replace(interactiveRecord(ownID), "cli", "claude-desktop", 1)
	other := strings.Replace(record, ownID, "another-session", 1)
	if out, code := openWindowWithWorker(t, worker, other).result(t); code == "0" || !strings.Contains(out, "runs session another-session") {
		t.Fatalf("different session: exit %s, %s", code, out)
	}
	e.in.SetApproval("pending")
	w := openWindowWithWorker(t, worker, record)
	if out, code := w.result(t); code != "0" || !strings.Contains(out, "/stream-approvals/") {
		t.Fatalf("desktop attachment: exit %s, %s", code, out)
	}
	if ids := e.in.IDs(); len(ids) != 0 {
		t.Fatalf("uploaded before approval: %v", ids)
	}
	e.in.SetApproval("approved")
	streamtest.WaitFor(t, "approved desktop history", func() bool { return len(e.in.Events(ownID)) >= 4 })
	w.quit()
	streamtest.WaitFor(t, "desktop close", func() bool { return slices.Contains(e.in.Stored(ownID), streamtest.KindClose) })
	if ids := e.in.IDs(); !slices.Equal(ids, []string{ownID}) {
		t.Fatalf("uploaded sessions: %v", ids)
	}
}
