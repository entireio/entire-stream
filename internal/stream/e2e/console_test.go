//nolint:goconst // the tests' literal inputs and outputs, as written
package e2e

import (
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

const startNotice = "This session's page on entire.com shows it live. `/exit` ends it."

// A console session start to end: the start notice, a prompt, a
// permission answered y in the terminal, /exit. Claude ran headless with
// the driver's flags; entire-api got the host, its turn and the answered
// request, and the transcript stream got the session from open to close.
func TestConsolePromptPermissionExit(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{
		"list files": {{Tool: "Bash", Input: "ls", Ask: true}, {Text: "listed"}},
	}})
	x := r.start("claude", "--console", "--", "--model", "haiku")
	x.see(startNotice)
	x.see("[idle | Claude Code 2.1.3]") // before a turn: the version claude --version gave
	x.send("list files")
	x.see("? #1 Allow Bash: ls [y/n]")
	x.send("y")
	x.see("listed")
	x.see("[idle | Ask | Claude Code 2.1.3]") // the status line, as the turn reported it, its mode as the page names it
	id := r.sessionID()
	r.waitKind(id, "turn.end")
	x.send("/clear")
	x.see("- /clear starts a new conversation, which the console doesn't follow yet: exit and start a new console.")
	x.send("/Reset") // in any case, and its possible aliases
	x.see("- /reset may start a new conversation, as /clear does")
	x.send("/NEW")
	x.see("- /new may start a new conversation, as /clear does")
	x.send("/cost") // a typed slash command goes to Claude as typed
	streamtest.WaitFor(t, "/cost to reach claude", func() bool { return slices.Contains(prompts(r), "/cost") })
	for _, p := range prompts(r) {
		if slices.Contains([]string{"/clear", "/reset", "/new"}, strings.ToLower(p)) {
			t.Fatalf("%s reached claude", p)
		}
	}
	x.send("/exit")
	if code := x.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
	// the host's delivery summary, from its log, ends what the terminal shows
	if out := x.out.String(); !strings.Contains(out, "streamed claude:"+id+": ") || !strings.Contains(out, "the stream is closed") {
		t.Fatalf("no delivery summary in:\n%s", out)
	}
	want := []string{"-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose",
		"--permission-prompt-tool", "stdio", "--session-id", id, "--model", "haiku"}
	if args := r.claude.Args(t); !slices.Equal(args, want) {
		t.Fatalf("claude ran with %q", args)
	}
	var allowed bool
	for _, m := range r.claude.Stdin(t) {
		if resp, ok := m["response"].(map[string]any); ok {
			if inner, ok := resp["response"].(map[string]any); ok {
				allowed = allowed || inner["behavior"] == "allow"
			}
		}
	}
	if !allowed {
		t.Fatal("claude got no allow")
	}
	kinds := r.kinds(id)
	for _, k := range []string{"host.online", "terminal.attached", "turn.start", "permission.requested", "permission.answered", "turn.end"} {
		if !slices.Contains(kinds, k) {
			t.Fatalf("control log %v has no %s", kinds, k)
		}
	}
	var st struct {
		Phase string `json:"phase"`
	}
	if err := json.Unmarshal(r.model.State(id), &st); err != nil || st.Phase != "ended" {
		t.Fatalf("last host/state %s", r.model.State(id))
	}
	streamtest.WaitFor(t, "the session closed", func() bool {
		stored := r.model.Stored(id)
		return len(stored) > 0 && stored[0] == streamtest.KindOpen && stored[len(stored)-1] == streamtest.KindClose
	})
}

func skipWithoutSIGINT(t *testing.T) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("no SIGINT to send a process on Windows")
	}
}

// Ctrl-C stops the running turn only: the session goes on.
func TestConsoleCtrlCStopsTheTurn(t *testing.T) {
	skipWithoutSIGINT(t)
	r := newRig(t, streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{
		"wait": {{Tool: "Bash", Input: "sleep 60", Block: true}},
		"*":    {{Text: "still here"}},
	}})
	x := r.start("claude", "--console")
	x.see(startNotice)
	x.send("wait")
	x.see("* Bash sleep 60")
	if err := x.cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	id := r.sessionID()
	r.waitKind(id, "turn.end")
	x.send("hello")
	x.see("still here")
	x.send("/exit")
	if code := x.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
	for _, e := range r.model.Log(id) {
		if e.Kind == "turn.end" {
			if !strings.Contains(string(e.Body), `"reason":"interrupted"`) || !strings.Contains(string(e.Body), `"by":"terminal"`) {
				t.Fatalf("first turn.end %s", e.Body)
			}
			break
		}
	}
}

// Ctrl-C stops a long tool's turn, then /exit: Claude (2.1.337) exits 1 at
// its input's end after an interrupted turn. The host ended it, so the
// session ends cleanly: exit 0, no "Claude exited", no resume hint.
func TestConsoleExitAfterCtrlCIsClean(t *testing.T) {
	skipWithoutSIGINT(t)
	r := newRig(t, streamtest.ClaudeScenario{SoreAfterInterrupt: true, Turns: map[string][]streamtest.FakeStep{
		"wait": {{Tool: "Bash", Input: "ping -c 120 127.0.0.1", Block: true}},
	}})
	x := r.start("claude", "--console")
	x.see(startNotice)
	x.send("wait")
	x.see("* Bash ping -c 120 127.0.0.1")
	if err := x.cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	id := r.sessionID()
	r.waitKind(id, "turn.end")
	x.send("/exit")
	if code := x.exit(); code != 0 || strings.Contains(x.out.String(), "Claude exited") || strings.Contains(x.out.String(), "Resume it") {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
	if slices.Contains(r.kinds(id), "failure") {
		t.Fatalf("control log %v has a failure", r.kinds(id))
	}
}

// A prompt typed during a long tool turn is written to Claude at once, and
// Claude holds it for its next turn; /exit then interrupts the turn and
// ends Claude before it takes that prompt in: no turn, so no tool, runs
// after the user ended (in bypass, tools would run unasked).
func TestConsoleExitRunsNoQueuedPrompt(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{
		"wait": {{Tool: "Bash", Input: "sleep 60", Block: true}},
		"*":    {{Tool: "Bash", Input: "touch after-the-end"}, {Text: "ran after the end"}},
	}})
	x := r.start("claude", "--console")
	x.see(startNotice)
	x.send("wait")
	x.see("* Bash sleep 60")
	x.send("next")
	streamtest.WaitFor(t, "the queued prompt to reach claude", func() bool { return slices.Contains(prompts(r), "next") })
	x.send("/exit")
	if code := x.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
	if turns := r.claude.Turns(t); !slices.Equal(turns, []string{"wait"}) {
		t.Fatalf("claude ran turns %q after /exit; printed:\n%s", turns, x.out)
	}
	interrupted := false
	for _, m := range r.claude.Stdin(t) {
		interrupted = interrupted || m["type"] == "control_request"
	}
	if !interrupted || strings.Contains(x.out.String(), "ran after the end") {
		t.Fatalf("interrupt sent %v; printed:\n%s", interrupted, x.out)
	}
}

// A host whose transcript stream never started (Claude wrote nothing: the
// session ends before its first prompt) still starts and ends its own
// part of the session's log, and the terminal's end summary is that
// part's: a line an earlier run left at the log's end is never printed as
// this run's.
func TestConsoleEndSummaryIsItsOwnRuns(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{"*": {{Text: "ok"}}}})
	x := r.start("claude", "--console")
	x.see(startNotice)
	id := r.sessionID()
	log := filepath.Join(r.repo, ".entire", "tmp", "logs", "claude-"+id+".log")
	streamtest.WaitFor(t, "the host's run in the session's log", func() bool {
		data, err := os.ReadFile(log)
		return err == nil && strings.Contains(string(data), "): streaming started")
	})
	f, err := os.OpenFile(log, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteString("Error: an earlier run's stale line\n")
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		t.Fatal(err)
	}
	x.send("/exit")
	if code := x.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
	if strings.Contains(x.out.String(), "stale line") {
		t.Fatalf("the terminal printed another run's line as its summary:\n%s", x.out)
	}
}

// The login expires mid-session: Claude keeps running, the terminal says
// so; after `entire login` the host and the transcript stream resume by
// themselves, the stream on the same stream with the same seqs.
func TestConsoleLoginExpiryThenResume(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{"*": {{Text: "ok"}}}})
	x := r.start("claude", "--console")
	x.see(startNotice)
	x.send("one")
	x.see("ok")
	id := r.sessionID()
	r.waitKind(id, "turn.end")
	streamtest.WaitFor(t, "the first turn's records", func() bool { return len(r.model.Stored(id)) >= 2 })
	r.model.SetToken("token-1", "") // the login expired
	x.send("two")
	x.see("login expired: run `entire login`")
	r.model.SetToken("token-2", streamtest.Owner)
	r.login("token-2")
	x.see("Entire login works again")
	streamtest.WaitFor(t, "the second turn's end", func() bool {
		n := 0
		for _, k := range r.kinds(id) {
			if k == "turn.end" {
				n++
			}
		}
		return n == 2
	})
	x.send("/exit")
	if code := x.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
	if streams := r.model.StreamIDs(id); len(streams) != 1 {
		t.Fatalf("the transcript went on %d streams, want the same one", len(streams))
	}
	if stored := r.model.Stored(id); stored[len(stored)-1] != streamtest.KindClose {
		t.Fatalf("stored %v", stored)
	}
}

// A session whose host runs on another machine is refused before Claude
// starts, naming that machine.
func TestConsoleRefusedWhileRunningElsewhere(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{})
	const id = "6f1c2a8e-4b3d-4e5f-9a7b-1c2d3e4f5a6b"
	r.model.OpenSession(id, streamtest.Owner)
	r.model.Hold(id, "01JF0000000000000000000000", "other-machine")
	x := r.start("claude:"+id, "--console")
	if code := x.exit(); code != 1 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
	if want := "running on other-machine: reattach there with `entire stream claude:" + id + " --console`, or End it from the session's page"; !strings.Contains(x.out.String(), want) {
		t.Fatalf("printed:\n%s\nwant %s", x.out, want)
	}
	if args := r.claude.Args(t); args != nil {
		t.Fatalf("claude ran: %q", args)
	}
}

// Against a server without the console routes (cells deploy at different
// times), --console fails clearly before Claude starts.
func TestConsoleNeedsTheConsoleRoutes(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{})
	r.model.NoConsole()
	x := r.start("claude", "--console")
	if code := x.exit(); code == 0 {
		t.Fatalf("exit 0; printed:\n%s", x.out)
	}
	if !strings.Contains(x.out.String(), "--console needs a newer Entire server") {
		t.Fatalf("printed:\n%s", x.out)
	}
	if args := r.claude.Args(t); args != nil {
		t.Fatalf("claude ran: %q", args)
	}
}

// A cell that doesn't hold the repo answers 404 "repo not in this region"
// without a code. That is no older server: the host retries its register
// once (after refreshing the target, which the rig's ENTIRE_STREAM_API and
// ENTIRE_STREAM_REPO_ID make a no-op: the same model answers, now holding
// the repo; livestream.TestRegisterHostNotInRegion covers the move to
// another target) and the session runs.
func TestConsoleRetriesARegion404sRegisterOnce(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{"hello": {{Text: "hi there"}}}})
	r.model.Elsewhere(1)
	x := r.start("claude", "--console")
	x.see(startNotice)
	x.send("hello")
	x.see("hi there")
	x.send("/exit")
	if code := x.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
	var registers []int
	for _, c := range r.model.Calls() {
		if c.Route == "register" {
			registers = append(registers, c.Status)
		}
	}
	if len(registers) < 2 || registers[0] != 404 || registers[len(registers)-1] != 200 { // 404s between: no_live_session, until the stream opens it
		t.Fatalf("register answers %v", registers)
	}
	if strings.Contains(x.out.String(), "newer Entire server") || strings.Contains(x.out.String(), "another Entire region") {
		t.Fatalf("printed:\n%s", x.out)
	}
}

// A repo its target's cell still doesn't hold, after the target was asked
// again, is said as such, with the fix, before Claude starts: not as a
// server without the console.
func TestConsoleSaysTheRepoIsInAnotherRegion(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{})
	r.model.Elsewhere(-1)
	x := r.start("claude", "--console")
	if code := x.exit(); code == 0 {
		t.Fatalf("exit 0; printed:\n%s", x.out)
	}
	out := x.out.String()
	if !strings.Contains(out, "This repository is served from another Entire region") ||
		!strings.Contains(out, "ENTIRE_STREAM_API and ENTIRE_STREAM_REPO_ID are set: unset them") || strings.Contains(out, "newer Entire server") {
		t.Fatalf("printed:\n%s", out)
	}
	if args := r.claude.Args(t); args != nil {
		t.Fatalf("claude ran: %q", args)
	}
}

// prompts are the prompts the fake claude read, in order.
func prompts(r *rig) []string {
	var out []string
	for _, m := range r.claude.Stdin(r.t) {
		if msg, ok := m["message"].(map[string]any); ok && m["type"] == "user" {
			if text, ok := msg["content"].(string); ok {
				out = append(out, text)
			}
		}
	}
	return out
}

// Someone else's session is refused before Claude starts, with the fix.
func TestConsoleRefusedOnSomeoneElsesSession(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{})
	const id = "7a2d3b9f-5c4e-4f6a-8b7c-2d3e4f5a6b7c"
	r.model.OpenSession(id, streamtest.Teammate)
	x := r.start("claude:"+id, "--console")
	if code := x.exit(); code != 1 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
	if !strings.Contains(x.out.String(), "Signed in to Entire as a different account: run `entire login` as yourself.") ||
		strings.Contains(x.out.String(), "signed in as") {
		t.Fatalf("printed:\n%s", x.out)
	}
	if args := r.claude.Args(t); args != nil {
		t.Fatalf("claude ran: %q", args)
	}
}

// A --console whose input is at its end from the start (/dev/null) does
// not hang, nor leave a host running that nobody can type to: the end of
// the input ends the session at once, nothing running.
func TestConsoleInputAtItsEnd(t *testing.T) {
	_ = newRig(t, streamtest.ClaudeScenario{})
	out := runToItsEnd(t, nil) // the null device
	if !strings.Contains(out, startNotice) || !strings.Contains(out, "Input ended") {
		t.Fatalf("printed:\n%s", out)
	}
}

// Piped prompts run to their end: the input's end (here after a last line
// without its newline, still a prompt) ends the session once Claude is
// idle, not mid-turn.
func TestConsolePipedPromptRunsToItsEnd(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{
		"first": {{Text: "one done"}}, "second": {{Text: "two done"}}}})
	out := runToItsEnd(t, strings.NewReader("first\nsecond"))
	if !strings.Contains(out, "one done") || !strings.Contains(out, "two done") || strings.Contains(out, "(interrupted)") {
		t.Fatalf("printed:\n%s", out)
	}
	if got := prompts(r); !slices.Equal(got, []string{"first", "second"}) {
		t.Fatalf("claude read %q", got)
	}
}

// runToItsEnd runs entire stream claude --console with stdin as its input
// (nil: the null device) until it returns (bounded), and checks it left no
// host: its summary was printed once the host exited, and no socket or
// registry entry is left. It returns what the command printed.
func runToItsEnd(t *testing.T, stdin io.Reader) string {
	t.Helper()
	cmd := exec.Command(streamBin, "claude", "--console") //nolint:noctx // bounded below
	out := &streamtest.SyncBuffer{}
	cmd.Stdin, cmd.Stdout, cmd.Stderr = stdin, out, out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("%v; printed:\n%s", err, out)
		}
	case <-time.After(30 * time.Second):
		_ = cmd.Process.Kill() //nolint:errcheck // it may have just ended
		t.Fatalf("still running (killed: %v); it printed:\n%s", <-done, out)
	}
	if strings.Contains(out.String(), "still sending") {
		t.Fatalf("the host didn't exit; printed:\n%s", out)
	}
	left, err := filepath.Glob(filepath.Join(os.TempDir(), "entire-stream*", "*.sock"))
	if err != nil {
		t.Fatal(err)
	}
	hosts, err := filepath.Glob(filepath.Join(os.TempDir(), "entire-stream*", "hosts", "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(left)+len(hosts) > 0 {
		t.Fatalf("left behind: %q %q", left, hosts)
	}
	return out.String()
}
