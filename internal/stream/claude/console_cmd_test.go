//nolint:goconst // the scenarios' prompts
package claude

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

type consoleCmd struct {
	run     streamtest.ConsoleRun
	console *streamtest.Console
	in      *io.PipeWriter
	out     *streamtest.SyncBuffer
	done    chan error
	repo    string
	machine string
}

func startConsoleCmd(t *testing.T, o streamtest.ConsoleOptions, sc streamtest.ClaudeScenario, args ...string) *consoleCmd {
	t.Helper()
	dir := streamtest.Checkout(t)
	console, api := streamtest.NewConsole(t, o)
	run := streamtest.ConsoleClaude(t, dir, api, sc)
	endHostsAtCleanup(t) // registered after the test's folders and servers: it runs before their removal
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	machine, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	inR, inW := io.Pipe()
	c := &consoleCmd{run: run, console: console, in: inW, out: &streamtest.SyncBuffer{}, done: make(chan error, 1), repo: repo, machine: machine}
	go func() { c.done <- Run(t.Context(), append([]string{"--console"}, args...), inR, c.out, c.out) }()
	t.Cleanup(func() {
		_ = inW.Close() // Ctrl-D: the session ends
		select {
		case err := <-c.done:
			if err != nil {
				t.Logf("entire stream claude --console: %v", err)
			}
		case <-time.After(30 * time.Second):
			t.Error("entire stream claude --console did not return")
		}
	})
	return c
}

func (c *consoleCmd) say(t *testing.T, line string) {
	t.Helper()
	if _, err := io.WriteString(c.in, line+"\n"); err != nil {
		t.Fatal(err)
	}
}

func (c *consoleCmd) waitOut(t *testing.T, want string) {
	t.Helper()
	streamtest.WaitFor(t, "output "+strings.TrimSpace(want), func() bool { return strings.Contains(c.out.String(), want) })
}

func (c *consoleCmd) exit(t *testing.T) error {
	t.Helper()
	c.say(t, "/exit")
	select {
	case err := <-c.done:
		c.done <- err // for the cleanup
		return err
	case <-time.After(30 * time.Second):
		t.Fatal("/exit did not end the session")
		return nil
	}
}

func (c *consoleCmd) wrote(t *testing.T, n int) []string {
	t.Helper()
	streamtest.WaitFor(t, "prompts written", func() bool { return len(c.run.Prompts(t)) >= n })
	return c.run.Prompts(t)
}

var okTurn = streamtest.ClaudeScenario{Commands: []string{"review", "config"}, Hidden: []string{"config"},
	Turns: map[string][]streamtest.FakeStep{"*": {{Text: "ok"}}}}

func TestConsolePromptsFromTerminalAndWeb(t *testing.T) {
	c := startConsoleCmd(t, streamtest.ConsoleOptions{}, okTurn)
	id := c.run.SessionID(t)
	c.say(t, "fix the flaky test")
	c.waitOut(t, "Claude: ok\n")
	streamtest.WaitFor(t, "connected", func() bool { return c.console.Connected(id) })
	c.console.WebPrompt(id, "now run vet")
	c.waitOut(t, "› (web) now run vet\n")
	if got := c.wrote(t, 2); !slices.Equal(got, []string{"fix the flaky test", "now run vet"}) {
		t.Fatalf("written %q", got)
	}
	if err := c.exit(t); err != nil {
		t.Fatal(err)
	}
	stored := c.console.Stored(id)
	if len(stored) < 3 || stored[0] != streamtest.KindOpen || stored[len(stored)-1] != streamtest.KindClose {
		t.Fatalf("stored %v: the transcript streams as today", stored)
	}
	events := c.console.Events(id)
	for _, k := range []string{"terminal.attached", "prompt.sent", "turn.start", "prompt.read", "turn.end", "terminal.detached"} {
		if !slices.Contains(events, k) {
			t.Errorf("no %s in %v", k, events)
		}
	}
	if strings.Count(strings.Join(events, " "), "prompt.read") != 2 {
		t.Errorf("events %v: want a prompt.read for each prompt", events)
	}
}

func TestConsoleMidTurnPromptWrittenAtOnce(t *testing.T) {
	sc := streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{
		"run the tests":   {{Tool: "Bash", ID: "toolu_1", Input: json.RawMessage(`{"command":"go test ./..."}`)}, {SleepMS: 800, Text: "DONE"}},
		"also say BANANA": {{Text: "BANANA"}},
	}}
	c := startConsoleCmd(t, streamtest.ConsoleOptions{}, sc)
	id := c.run.SessionID(t)
	c.say(t, "run the tests")
	c.waitOut(t, "● Bash go test ./...\n")
	c.say(t, "also say BANANA")
	c.waitOut(t, "› also say BANANA  (sent · Claude reads it after the current step)\n")
	c.waitOut(t, "Claude: BANANA\n")
	streamtest.WaitFor(t, "turn.end", func() bool { return slices.Contains(c.console.Events(id), "turn.end") })
	if n := strings.Count(strings.Join(c.console.Events(id), " "), "turn.start"); n != 1 {
		t.Fatalf("%d turns, want the mid-turn prompt to join the running one", n)
	}
}

func askScenario() streamtest.ClaudeScenario {
	return streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{
		"push it": {{Tool: "Bash", ID: "toolu_p", Input: json.RawMessage(`{"command":"git push"}`), Ask: true}, {Text: "done"}},
	}}
}

func answerSent(t *testing.T, run streamtest.ConsoleRun) []string {
	t.Helper()
	var out []string
	for _, m := range run.StdinLines(t) {
		if m["type"] == "control_response" {
			out = append(out, fmt.Sprint(field(m, "response", "response", "behavior")))
		}
	}
	return out
}

func TestConsolePermissionAnsweredInBothWindows(t *testing.T) {
	t.Run("terminal first", func(t *testing.T) {
		c := startConsoleCmd(t, streamtest.ConsoleOptions{}, askScenario())
		id := c.run.SessionID(t)
		c.say(t, "push it")
		c.waitOut(t, "⚠ Permission: Bash `git push` — [a]llow [d]eny   (also on entire.com)\n")
		c.say(t, "a")
		c.waitOut(t, "✓ Bash `git push`: Allowed in terminal\n")
		c.console.WebAnswer(id, "req-toolu_p", "deny", "")
		c.waitOut(t, "Claude: done\n")
		if got := answerSent(t, c.run); !slices.Equal(got, []string{"allow"}) {
			t.Fatalf("answers written %v, want one allow", got)
		}
		streamtest.WaitFor(t, "resolved", func() bool { return len(c.console.Resolutions(id)) == 1 })
		if got := c.console.Resolutions(id); got[0] != "req-toolu_p allowed terminal" {
			t.Fatalf("the page would show %v; want the host's outcome", got)
		}
	})
	t.Run("web first", func(t *testing.T) {
		c := startConsoleCmd(t, streamtest.ConsoleOptions{}, askScenario())
		id := c.run.SessionID(t)
		c.say(t, "push it")
		c.waitOut(t, "⚠ Permission")
		streamtest.WaitFor(t, "opened", func() bool { return len(c.console.Opened(id)) == 1 })
		c.console.WebAnswer(id, "req-toolu_p", "deny", "not on main")
		c.waitOut(t, "✗ Bash `git push`: Denied on web\n")
		c.say(t, "a") // too late: a prompt now, not an answer
		if got := answerSent(t, c.run); !slices.Equal(got, []string{"deny"}) {
			t.Fatalf("answers written %v, want one deny", got)
		}
		if got := c.console.Resolutions(id); len(got) != 1 || got[0] != "req-toolu_p denied web" {
			t.Fatalf("resolutions %v", got)
		}
	})
}

// A host that saved seq 1 and crashed before writing it, restarted:
// seq 1 is skipped (lost, never doubled), seq 2 is written.
func TestConsoleAckBeforeWrite(t *testing.T) {
	const id = "3f2c9a10-5b7e-4c1d-9e8f-0a1b2c3d4e5f"
	dir := streamtest.Checkout(t)
	console, api := streamtest.NewConsole(t, streamtest.ConsoleOptions{})
	run := streamtest.ConsoleClaude(t, dir, api, okTurn)
	// The crashed host's leftovers: its saved seq, and the session's transcript.
	streamtest.AppendTo(t, filepath.Join(dir, ".entire/tmp/console", id+".json"), `{"lastSeq":1,"running":true}`)
	cwd := resolved(t, dir)
	streamtest.AppendTo(t, filepath.Join(run.Home, "projects", streamtest.ClaudeProjectDir(cwd), id+".jsonl"), streamtest.ClaudeLine(cwd, id, 1))
	console.WebPrompt(id, "first") // seq 1: still in the server's snapshot (worst case)
	console.WebPrompt(id, "second")
	out := &streamtest.SyncBuffer{}
	inR, inW := io.Pipe()
	done := make(chan error, 1)
	go func() { done <- Run(t.Context(), []string{"--", resumeOption, id}, inR, out, out) }() // claude:<id> of a console session
	streamtest.WaitFor(t, "second written", func() bool { return slices.Contains(run.Prompts(t), "second") })
	_ = inW.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := run.Prompts(t); slices.Contains(got, "first") {
		t.Fatalf("written %q: seq 1 was saved before the crash and must not be written again", got)
	}
	if !slices.Equal(console.Acks(), []int64{2}) {
		t.Fatalf("acks %v, want [2]", console.Acks())
	}
}

func TestConsoleLateAckRefusedAndDropped(t *testing.T) {
	c := startConsoleCmd(t, streamtest.ConsoleOptions{}, okTurn)
	id := c.run.SessionID(t)
	streamtest.WaitFor(t, "connected", func() bool { return c.console.Connected(id) })
	c.console.WebPromptLate(id, "too late")
	c.console.WebPrompt(id, "in time")
	streamtest.WaitFor(t, "in time", func() bool { return slices.Contains(c.run.Prompts(t), "in time") })
	if slices.Contains(c.run.Prompts(t), "too late") {
		t.Fatal("an undelivered prompt was written")
	}
	if err := c.exit(t); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(streamtest.StatusLogs(t, c.repo), "came too late (the page offers Resend); dropped") {
		t.Fatalf("log:\n%s", streamtest.StatusLogs(t, c.repo))
	}
}

func TestConsoleOldServerFallsBackToStreaming(t *testing.T) {
	c := startConsoleCmd(t, streamtest.ConsoleOptions{Old: true}, okTurn)
	id := c.run.SessionID(t)
	c.waitOut(t, "✗ This Entire server doesn't support web control yet; the web can watch but not type\n")
	c.say(t, "hello")
	c.waitOut(t, "Claude: ok\n")
	if err := c.exit(t); err != nil {
		t.Fatal(err)
	}
	if stored := c.console.Stored(id); len(stored) < 3 || stored[len(stored)-1] != streamtest.KindClose {
		t.Fatalf("stored %v: it streams as today", stored)
	}
}

func TestConsoleCtrlCInterrupts(t *testing.T) {
	c := startConsoleCmd(t, streamtest.ConsoleOptions{}, streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{
		"wait": {{Tool: "Bash", ID: "toolu_w", Input: json.RawMessage(`{"command":"sleep 30"}`), Block: true}},
	}})
	id := c.run.SessionID(t)
	c.say(t, "wait")
	c.waitOut(t, "● Bash sleep 30\n")
	c.say(t, "\x03") // Ctrl-C through a pipe
	streamtest.WaitFor(t, "turn.end", func() bool { return c.console.EventBody(id, "turn.end") != nil })
	var end struct {
		Reason string `json:"reason"`
		By     string `json:"by"`
	}
	if err := json.Unmarshal(c.console.EventBody(id, "turn.end"), &end); err != nil {
		t.Fatal(err)
	}
	if end.Reason != "interrupted" || end.By != "terminal" {
		t.Fatalf("turn.end %+v", end)
	}
	var sent []string
	for _, m := range c.run.StdinLines(t) {
		if m["type"] == "control_request" {
			sent = append(sent, fmt.Sprint(field(m, "request", "subtype")))
		}
	}
	if !slices.Equal(sent, []string{"interrupt"}) {
		t.Fatalf("control requests %v", sent)
	}
}

func TestConsoleNoPromptWrittenTwiceAcrossAReconnect(t *testing.T) {
	c := startConsoleCmd(t, streamtest.ConsoleOptions{}, okTurn)
	id := c.run.SessionID(t)
	streamtest.WaitFor(t, "connected", func() bool { return c.console.Connected(id) })
	c.console.WebPrompt(id, "one")
	c.wrote(t, 1)
	c.console.Drop(id)
	streamtest.WaitFor(t, "reconnected", func() bool { return c.console.Connects(id) == 2 && c.console.Connected(id) })
	c.console.WebPrompt(id, "two")
	c.wrote(t, 2) // a snapshot's prompt written again would come before "two"
	if got := c.run.Prompts(t); !slices.Equal(got, []string{"one", "two"}) {
		t.Fatalf("written %q", got)
	}
}

func TestConsoleNoWebIsViewOnly(t *testing.T) {
	c := startConsoleCmd(t, streamtest.ConsoleOptions{}, okTurn, "--no-web")
	id := c.run.SessionID(t)
	streamtest.WaitFor(t, "connected", func() bool { return c.console.Connected(id) })
	c.console.WebPrompt(id, "from the web")
	// The server's reconnect follows the prompt on the channel: once the
	// host reconnected, it had the prompt, and a terminal prompt after it
	// is handled after it.
	c.console.Reconnect(id)
	streamtest.WaitFor(t, "the reconnect", func() bool { return c.console.Connects(id) == 2 })
	c.say(t, "from here")
	c.waitOut(t, "Claude: ok\n")
	if got := c.run.Prompts(t); !slices.Equal(got, []string{"from here"}) {
		t.Fatalf("written %q", got)
	}
	c.waitOut(t, "web control: view-only")
}

// Each failure the terminal shows, with its fix and real values.
func TestConsoleFailureMessages(t *testing.T) {
	t.Run("too old", func(t *testing.T) {
		sc := okTurn
		sc.Version = "2.1.300"
		c := startConsoleCmd(t, streamtest.ConsoleOptions{}, sc)
		err := <-c.done
		c.done <- err
		if err == nil {
			t.Fatal("an old claude was driven")
		}
		c.waitOut(t, "✗ Claude Code 2.1.300 found; the console needs ≥ 2.1.333\n  → Run claude update, then rerun entire stream claude --console\n")
		if len(c.run.Prompts(t)) != 0 {
			t.Fatal("claude ran")
		}
	})
	t.Run("missing", func(t *testing.T) {
		dir := streamtest.Checkout(t)
		_, api := streamtest.NewConsole(t, streamtest.ConsoleOptions{})
		streamtest.LiveEnv(t, dir, "", api, t.TempDir()) // TestMain hid any real claude
		out := &streamtest.SyncBuffer{}
		if err := Run(t.Context(), []string{"--console"}, strings.NewReader(""), out, out); err == nil {
			t.Fatal("no error without claude")
		}
		want := "✗ Claude Code not found on PATH; the console needs ≥ 2.1.333\n  → Install it (curl -fsSL https://claude.ai/install.sh | bash), then rerun entire stream claude --console\n"
		if !strings.Contains(out.String(), want) {
			t.Fatalf("output\n%s\nwant\n%s", out.String(), want)
		}
	})
	t.Run("claude stopped", func(t *testing.T) {
		sc := streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{
			"go": {{Exit: &streamtest.FakeExit{Code: 1, Stderr: "Error: API key sk-ant-api03-" + strings.Repeat("B", 90) + " revoked\n"}}},
		}}
		c := startConsoleCmd(t, streamtest.ConsoleOptions{}, sc)
		id := c.run.SessionID(t)
		c.say(t, "go")
		c.waitOut(t, "✗ Claude stopped: Error: API key ")
		c.waitOut(t, "  → Run entire stream claude:"+id+" in "+c.repo+" on "+c.machine+"\n")
		if strings.Contains(c.out.String(), strings.Repeat("B", 90)) {
			t.Fatal("the stderr line was shown unredacted")
		}
		err := c.exit(t)
		var exit *agentrun.ExitCodeError
		if !errors.As(err, &exit) || exit.Code != 1 {
			t.Fatalf("exit %v, want claude's 1", err)
		}
	})
	t.Run("second host", func(t *testing.T) {
		const id = "3f2c9a10-5b7e-4c1d-9e8f-0a1b2c3d4e5f"
		dir := streamtest.Checkout(t)
		console, api := streamtest.NewConsole(t, streamtest.ConsoleOptions{})
		run := streamtest.ConsoleClaude(t, dir, api, okTurn)
		cwd := resolved(t, dir)
		streamtest.AppendTo(t, filepath.Join(run.Home, "projects", streamtest.ClaudeProjectDir(cwd), id+".jsonl"), streamtest.ClaudeLine(cwd, id, 1))
		console.SetOtherHost(id, "01OTHERHOST", "laptop-2")
		out := &streamtest.SyncBuffer{}
		if err := Run(t.Context(), []string{"--console", "--", resumeOption, id}, strings.NewReader(""), out, out); err == nil {
			t.Fatal("a second host started")
		}
		want := "✗ This session is already running on laptop-2\n  → Run entire stream claude:" + id + " there to attach; entire stream list --live shows where\n"
		if !strings.Contains(out.String(), want) {
			t.Fatalf("output\n%s\nwant\n%s", out.String(), want)
		}
	})
	t.Run("command needs claude's own UI", func(t *testing.T) {
		sc := okTurn
		sc.Turns = map[string][]streamtest.FakeStep{"/help": {{Unavailable: "/help"}}, "*": {{Text: "ok"}}}
		c := startConsoleCmd(t, streamtest.ConsoleOptions{}, sc)
		c.say(t, "hello") // the first turn's init gives the hidden list
		c.waitOut(t, "Claude: ok\n")
		c.say(t, "/config")
		c.waitOut(t, "✗ /config isn't available here; run it in Claude directly\n")
		c.say(t, "/help")
		c.waitOut(t, "✗ /help isn't available here; run it in Claude directly\n")
		if slices.Contains(c.run.Prompts(t), "/config") {
			t.Fatal("/config was sent to claude")
		}
	})
	t.Run("permission expired", func(t *testing.T) {
		c := startConsoleCmd(t, streamtest.ConsoleOptions{}, askScenario())
		c.say(t, "push it")
		c.waitOut(t, "⚠ Permission")
		c.say(t, "\x03")
		c.waitOut(t, "Bash `git push`: Expired: the turn ended before an answer\n  → Claude will ask again if it still needs it\n")
	})
	t.Run("login expired", func(t *testing.T) {
		c := startConsoleCmd(t, streamtest.ConsoleOptions{}, okTurn)
		id := c.run.SessionID(t)
		streamtest.WaitFor(t, "connected", func() bool { return c.console.Connected(id) })
		c.console.SetUnauthorized(true)
		c.console.Drop(id)
		c.waitOut(t, "✗ Entire login expired. Your session keeps running here, but the web can't see or control it\n  → Run entire login in any terminal; it resumes by itself\n")
		c.say(t, "still working?")
		c.waitOut(t, "Claude: ok\n")
	})
	t.Run("network", func(t *testing.T) {
		c := startConsoleCmd(t, streamtest.ConsoleOptions{}, okTurn)
		id := c.run.SessionID(t)
		streamtest.WaitFor(t, "connected", func() bool { return c.console.Connected(id) })
		c.console.SetDown(true)
		c.console.Drop(id)
		c.waitOut(t, "✗ Reconnecting to Entire… (your session keeps running here)\n")
		c.console.SetDown(false)
		c.waitOut(t, "· Reconnected to Entire\n")
	})
}

func TestConsoleWarnsWhenPermissionsAreSkipped(t *testing.T) {
	c := startConsoleCmd(t, streamtest.ConsoleOptions{}, okTurn, "--", "--dangerously-skip-permissions")
	c.waitOut(t, "· Web control is on and permissions are skipped: anything typed on entire.com runs without asking\n")
	c.run.SessionID(t) // claude ran
	if args := strings.Join(c.run.AgentArgs(t), " "); !strings.Contains(args, "--dangerously-skip-permissions") {
		t.Fatalf("args %q: the owner's flag passes unchanged", args)
	}
}

// field is m's value at path (nested objects), or nil.
func field(m map[string]any, path ...string) any {
	var v any = m
	for _, k := range path {
		obj, ok := v.(map[string]any)
		if !ok {
			return nil
		}
		v = obj[k]
	}
	return v
}

// resolved is dir as git resolves it.
func resolved(t *testing.T, dir string) string {
	t.Helper()
	r, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestConsoleClearFollowsTheNewSession(t *testing.T) {
	const next = "9d1e8c70-2a4b-4f6e-8c0d-1e2f3a4b5c6d"
	sc := streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{
		"/clear": {{Reset: next}},
		"*":      {{Text: "ok"}},
	}}
	c := startConsoleCmd(t, streamtest.ConsoleOptions{}, sc)
	old := c.run.SessionID(t)
	c.say(t, "hello")
	c.waitOut(t, "Claude: ok\n")
	c.say(t, "/clear")
	c.waitOut(t, "· Cleared · continued in a new session ("+next+")\n")
	c.say(t, "after the clear")
	streamtest.WaitFor(t, "the reply after the clear", func() bool { return strings.Count(c.out.String(), "Claude: ok\n") == 2 })
	streamtest.WaitFor(t, "the new session's channel", func() bool { return c.console.Connected(next) })
	c.console.WebPrompt(next, "from the web")
	streamtest.WaitFor(t, "the web prompt", func() bool { return slices.Contains(c.run.Prompts(t), "from the web") })
	if err := c.exit(t); err != nil {
		t.Fatal(err)
	}
	if s := c.console.Stored(old); len(s) == 0 || s[len(s)-1] != streamtest.KindClose {
		t.Fatalf("old session %v: want closed", s)
	}
	if s := c.console.Stored(next); len(s) < 2 || s[0] != streamtest.KindOpen {
		t.Fatalf("new session %v: want streamed", s)
	}
	if !slices.Contains(c.console.Events(old), "session.cleared") {
		t.Fatalf("old session's events %v", c.console.Events(old))
	}
	if b := string(c.console.EventBody(old, "session.cleared")); b != `{"nextSessionId":"`+next+`"}` {
		t.Fatalf("session.cleared %s", b)
	}
	// The new session: its terminal attached, no turn before its first
	// prompt, and the same host online again (not a restart).
	evs := c.console.HostEvents(next)
	first, sent := slices.Index(evs, "turn.start"), slices.Index(evs, "prompt.sent")
	if len(evs) == 0 || evs[0] != "terminal.attached" || sent < 0 || first < sent {
		t.Fatalf("new session's events %v", evs)
	}
	if b := string(c.console.EventBody(next, "host.online")); strings.Contains(b, "restart") {
		t.Fatalf("host.online %s: the same host goes on", b)
	}
}

// entire-api answers 404 no_live_session until the session's first
// transcript line opens it: the host's calls made before (the terminal
// attached, the prompt sent, the turn started) wait for it, none lost.
func TestConsoleNothingLostBeforeTheSessionOpens(t *testing.T) {
	c := startConsoleCmd(t, streamtest.ConsoleOptions{OpenOnTranscript: true}, okTurn)
	id := c.run.SessionID(t)
	c.say(t, "hello")
	c.waitOut(t, "Claude: ok\n")
	want := []string{"terminal.attached", "prompt.sent", "turn.start", "prompt.read", "turn.end"}
	streamtest.WaitFor(t, "the host's events", func() bool { return slices.Equal(c.console.HostEvents(id), want) })
	// The latest state is queued after the events (a newer one replaces
	// it at the queue's end): it follows them.
	streamtest.WaitFor(t, "a host/state", func() bool { return c.console.LastState(id) != nil })
	// The host came online with its machine: its first state went before
	// its channel.
	if b := string(c.console.EventBody(id, "host.online")); b != `{"machine":"`+c.machine+`"}` {
		t.Fatalf("host.online %s", b)
	}
	if strings.Contains(streamtest.StatusLogs(t, c.repo), "refused") {
		t.Fatalf("a call was dropped:\n%s", streamtest.StatusLogs(t, c.repo))
	}
}

// A session run with --no-web stays view-only when it is resumed
// (claude:<id>), though the flag isn't given again.
func TestConsoleNoWebKeptOnResume(t *testing.T) {
	c := startConsoleCmd(t, streamtest.ConsoleOptions{}, okTurn, "--no-web")
	id := c.run.SessionID(t)
	c.say(t, "hello")
	c.waitOut(t, "Claude: ok\n")
	if err := c.exit(t); err != nil {
		t.Fatal(err)
	}
	out := &streamtest.SyncBuffer{}
	inR, inW := io.Pipe()
	done := make(chan error, 1)
	go func() { done <- Run(t.Context(), []string{"--", resumeOption, id}, inR, out, out) }() // claude:<id>
	for deadline := time.Now().Add(10 * time.Second); !strings.Contains(out.String(), "web control: view-only"); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("no view-only status:\n%s", out.String())
		}
	}
	c.console.WebPrompt(id, "from the web")
	if _, err := io.WriteString(inW, "from here\n"); err != nil {
		t.Fatal(err)
	}
	streamtest.WaitFor(t, "the terminal's prompt", func() bool { return slices.Contains(c.run.Prompts(t), "from here") })
	if err := inW.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if slices.Contains(c.run.Prompts(t), "from the web") {
		t.Fatal("a resumed --no-web session took a web prompt")
	}
}

// A claude whose first turn reports a version older than the console
// needs (its --version passed) is refused there: the failure is shown and
// logged, and the session ends.
func TestConsoleTooOldAtInit(t *testing.T) {
	sc := okTurn
	sc.InitVersion = "2.1.300"
	c := startConsoleCmd(t, streamtest.ConsoleOptions{}, sc)
	id := c.run.SessionID(t)
	c.say(t, "hello")
	c.waitOut(t, "✗ Claude Code 2.1.300 found; the console needs ≥ 2.1.333\n  → Run claude update, then rerun entire stream claude --console\n")
	select {
	case err := <-c.done:
		c.done <- err // for the cleanup
	case <-time.After(30 * time.Second):
		t.Fatal("the session did not end")
	}
	var failure struct {
		Kind   string            `json:"kind"`
		Values map[string]string `json:"values"`
	}
	if err := json.Unmarshal(c.console.EventBody(id, "failure"), &failure); err != nil {
		t.Fatal(err)
	}
	if failure.Kind != "claude_version" || failure.Values["version"] != "2.1.300" || failure.Values["minVersion"] != "2.1.333" {
		t.Fatalf("failure %+v", failure)
	}
}

// A subagent's messages nest under its Agent call while it runs, its
// permission request names it, and the host's state lists it under that
// call (toolUseId) for the web.
func TestConsoleSubagentWhileItRuns(t *testing.T) {
	sc := streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{"explore": {
		{Tool: "Agent", ID: "toolu_a", Input: json.RawMessage(`{"description":"find the race","subagent_type":"Explore"}`), Task: "find the race", AgentID: "task_1"},
		{Tool: "Bash", ID: "toolu_b", Input: json.RawMessage(`{"command":"go test ./..."}`), Parent: "toolu_a", AgentID: "task_1", Ask: true},
		{Text: "found it"},
	}}}
	c := startConsoleCmd(t, streamtest.ConsoleOptions{}, sc)
	c.say(t, "explore")
	c.waitOut(t, "● Agent find the race\n  ⎿ ● Bash go test ./...\n")
	c.waitOut(t, "⚠ Permission (find the race): Bash `go test ./...` — [a]llow [d]eny")
	want := `[{"id":"task_1","description":"find the race","type":"general-purpose","toolUseId":"toolu_a"}]`
	var st struct {
		Subagents json.RawMessage `json:"subagents"`
	}
	streamtest.WaitFor(t, "the running subagent in host/state", func() bool {
		return json.Unmarshal(c.console.LastState(c.run.SessionID(t)), &st) == nil && string(st.Subagents) == want
	})
	c.say(t, "a")
	c.waitOut(t, "Claude: found it\n")
}

// Slash commands from the web are read when Claude takes them in, though
// it never echoes them as typed: a custom one by its expansion, a local
// one by its reply; an unavailable one is a failure event for the page.
func TestConsoleWebSlashCommands(t *testing.T) {
	sc := okTurn
	sc.Expand = map[string]string{"/hello": "Say hello to the team"}
	sc.Turns = map[string][]streamtest.FakeStep{
		"/hello": {{Text: "hello team"}},
		"/cost":  {{Local: "Total cost: $0.00"}},
		"/help":  {{Unavailable: "/help"}},
	}
	c := startConsoleCmd(t, streamtest.ConsoleOptions{}, sc)
	id := c.run.SessionID(t)
	streamtest.WaitFor(t, "connected", func() bool { return c.console.Connected(id) })
	var want []string
	for _, p := range []struct{ prompt, out string }{
		{"/hello", "Claude: hello team\n"},
		{"/cost", "Total cost: $0.00"},
		{"/help", "✗ /help isn't available here; run it in Claude directly\n"},
	} {
		want = append(want, fmt.Sprintf(`{"seq":%d}`, c.console.WebPrompt(id, p.prompt)))
		c.waitOut(t, p.out)
	}
	streamtest.WaitFor(t, "every command read", func() bool {
		var got []string
		for _, b := range c.console.EventBodies(id, "prompt.read") {
			got = append(got, string(b))
		}
		return slices.Equal(got, want)
	})
	streamtest.WaitFor(t, "the unavailable command's failure", func() bool {
		b := c.console.EventBodies(id, "failure")
		return len(b) == 1 && string(b[0]) == `{"kind":"command_unavailable","values":{"command":"/help"}}`
	})
}

// The session host is a process of its own, not the command's: the
// conversation goes through it, and /exit ends it.
func TestConsoleHostRunsAsItsOwnProcess(t *testing.T) {
	c := startConsoleCmd(t, streamtest.ConsoleOptions{}, okTurn)
	id := c.run.SessionID(t)
	host, ok := agentrun.FindHost(id)
	if !ok || host.PID == os.Getpid() || host.Checkout != c.repo {
		t.Fatalf("host %+v, %v: want a registered process of its own", host, ok)
	}
	c.say(t, "hello")
	c.waitOut(t, "Claude: ok\n")
	if err := c.exit(t); err != nil {
		t.Fatal(err)
	}
	streamtest.WaitFor(t, "the host to end", func() bool { _, running := agentrun.FindHost(id); return !running })
}

// /detach leaves the session to its host: the command returns 0, and the
// host keeps running and writing web prompts.
func TestConsoleHostOutlivesItsTerminal(t *testing.T) {
	c := startConsoleCmd(t, streamtest.ConsoleOptions{}, okTurn)
	id := c.run.SessionID(t)
	host, ok := agentrun.FindHost(id)
	if !ok {
		t.Fatal("no host")
	}
	c.say(t, "/detach")
	if err := <-c.done; err != nil {
		t.Fatal(err)
	}
	c.done <- nil
	c.waitOut(t, "Detached. Session keeps running. Reattach: entire stream claude:"+id+"\n")
	if h, ok := agentrun.FindHost(id); !ok || h.PID != host.PID {
		t.Fatal("the host ended with its terminal")
	}
	c.console.WebPrompt(id, "while detached")
	streamtest.WaitFor(t, "the detached host writes it", func() bool { return slices.Contains(c.run.Prompts(t), "while detached") })
}

// Reattaching (entire stream claude:<id>) to a running host replays the
// session so far, the pending permission included, and it can be
// answered at once.
func TestConsoleReattachReplaysHistoryAndThePendingPermission(t *testing.T) {
	c := startConsoleCmd(t, streamtest.ConsoleOptions{}, askScenario())
	id := c.run.SessionID(t)
	c.say(t, "push it")
	c.waitOut(t, "⚠ Permission: Bash `git push`")
	c.say(t, "/detach")
	if err := <-c.done; err != nil {
		t.Fatal(err)
	}
	c.done <- nil
	out := &streamtest.SyncBuffer{}
	inR, inW := io.Pipe()
	done := make(chan error, 1)
	go func() { done <- Run(t.Context(), []string{"--", resumeOption, id}, inR, out, out) }() // claude:<id>
	streamtest.WaitFor(t, "the history", func() bool {
		s := out.String()
		return strings.Contains(s, "› push it\n") && strings.Contains(s, "⚠ Permission: Bash `git push` — [a]llow [d]eny")
	})
	if _, err := io.WriteString(inW, "a\n"); err != nil {
		t.Fatal(err)
	}
	streamtest.WaitFor(t, "allowed", func() bool { return strings.Contains(out.String(), "Allowed in terminal") })
	if _, err := io.WriteString(inW, "/exit\n"); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// A session resumed in a new host shows its conversation so far, from the
// transcript.
func TestConsoleResumedHostShowsTheConversation(t *testing.T) {
	c := startConsoleCmd(t, streamtest.ConsoleOptions{}, okTurn)
	id := c.run.SessionID(t)
	c.say(t, "hello")
	c.waitOut(t, "Claude: ok\n")
	if err := c.exit(t); err != nil {
		t.Fatal(err)
	}
	streamtest.WaitFor(t, "the host to end", func() bool { _, running := agentrun.FindHost(id); return !running })
	out := &streamtest.SyncBuffer{}
	inR, inW := io.Pipe()
	done := make(chan error, 1)
	go func() { done <- Run(t.Context(), []string{"--", resumeOption, id}, inR, out, out) }() // claude:<id>
	streamtest.WaitFor(t, "the conversation", func() bool { return strings.Contains(out.String(), "› hello\nClaude: ok\n") })
	if _, err := io.WriteString(inW, "/exit\n"); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// entire stream claude:<id> reattaches to the session's running host from
// any folder, not only its checkout: no second Claude resumes it.
func TestConsoleReattachFromAnotherFolder(t *testing.T) {
	c := startConsoleCmd(t, streamtest.ConsoleOptions{}, okTurn)
	id := c.run.SessionID(t)
	claudePID := c.run.PID(t)
	c.say(t, "hello")
	c.waitOut(t, "Claude: ok\n")
	c.say(t, "/detach")
	if err := <-c.done; err != nil {
		t.Fatal(err)
	}
	c.done <- nil
	t.Chdir(t.TempDir()) // not a checkout at all
	out := &streamtest.SyncBuffer{}
	inR, inW := io.Pipe()
	done := make(chan error, 1)
	go func() { done <- Run(t.Context(), []string{"--", resumeOption, id}, inR, out, out) }() // claude:<id>
	streamtest.WaitFor(t, "the reattached history", func() bool { return strings.Contains(out.String(), "› hello\nClaude: ok\n") })
	if _, err := io.WriteString(inW, "/exit\n"); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if pid := c.run.PID(t); pid != claudePID {
		t.Fatalf("claude %d started again (was %d): want the running host reattached", pid, claudePID)
	}
}

// The host's own environment (the session it runs) is not Claude's.
func TestConsoleHostEnvIsNotClaudes(t *testing.T) {
	c := startConsoleCmd(t, streamtest.ConsoleOptions{}, okTurn)
	c.run.PID(t) // claude ran
	for _, kv := range c.run.Env(t) {
		if strings.HasPrefix(kv, agentrun.HostEnv+"=") || strings.HasPrefix(kv, "ENTIRE_STREAM_CONSOLE_RESUME=") {
			t.Fatalf("claude's environment has %s", kv)
		}
	}
}
