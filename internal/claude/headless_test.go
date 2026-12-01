//nolint:goconst // scenario values
package claude

import (
	"encoding/json"
	"fmt"
	"os/exec"
	"slices"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// TestFakeClaudeHelper is the fake claude of streamtest.ConsoleClaude.
func TestFakeClaudeHelper(t *testing.T) { streamtest.FakeClaudeHelper(t) }

func TestHeadlessArgs(t *testing.T) {
	t.Parallel()
	const id = "3f2c9a10-5b7e-4c1d-9e8f-0a1b2c3d4e5f"
	base := []string{"-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose",
		"--permission-prompt-tool", "stdio", "--replay-user-messages"}
	got := HeadlessArgs(id, false, []string{"--model", "haiku", "--permission-mode", "acceptEdits"})
	want := append(slices.Clone(base), "--session-id", id, "--model", "haiku", "--permission-mode", "acceptEdits")
	if !slices.Equal(got, want) {
		t.Errorf("new: %q\nwant %q", got, want)
	}
	got = HeadlessArgs(id, true, nil)
	want = append(slices.Clone(base), "--resume", id)
	if !slices.Equal(got, want) {
		t.Errorf("resume: %q\nwant %q", got, want)
	}
}

func TestVersionAtLeast(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		v    string
		want bool
	}{
		{"2.1.333", true}, {"2.1.334", true}, {"2.2.0", true}, {"10.0.0", true},
		{"2.1.332", false}, {"2.0.999", false}, {"1.9.9", false}, {"", false}, {"dev", false},
	} {
		if got := VersionAtLeast(tt.v, MinConsoleVersion); got != tt.want {
			t.Errorf("VersionAtLeast(%q) = %v, want %v", tt.v, got, tt.want)
		}
	}
}

func TestParseVersion(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{"2.1.333 (Claude Code)\n": "2.1.333", "2.1.40\n": "2.1.40", "": ""} {
		if got := parseVersion(in); got != want {
			t.Errorf("parseVersion(%q) = %q, want %q", in, got, want)
		}
	}
}

const headlessID = "3f2c9a10-5b7e-4c1d-9e8f-0a1b2c3d4e5f"

func startFake(t *testing.T, sc streamtest.ClaudeScenario) (*Headless, chan Output, streamtest.ConsoleRun) {
	t.Helper()
	dir := streamtest.Checkout(t)
	run := streamtest.ConsoleClaude(t, dir, "http://127.0.0.1:1", sc) // no API in these tests
	bin, err := exec.LookPath("claude")
	if err != nil {
		t.Fatal(err)
	}
	outs := make(chan Output, 100)
	h, err := StartHeadless(HeadlessConfig{Bin: bin, Args: HeadlessArgs(headlessID, false, nil), Dir: dir},
		func(o Output) { outs <- o })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := h.Stop(); err != nil {
			t.Error(err)
		}
		<-h.Done()
	})
	return h, outs, run
}

func waitKind(t *testing.T, outs chan Output, kind OutputKind) Output {
	t.Helper()
	timeout := time.After(10 * time.Second)
	for {
		select {
		case o := <-outs:
			if o.Kind == kind {
				return o
			}
		case <-timeout:
			t.Fatalf("no output of kind %d", kind)
		}
	}
}

func TestHeadlessVersion(t *testing.T) {
	dir := streamtest.Checkout(t)
	streamtest.ConsoleClaude(t, dir, "http://127.0.0.1:1", streamtest.ClaudeScenario{Version: "2.1.400"})
	bin, err := exec.LookPath("claude")
	if err != nil {
		t.Fatal(err)
	}
	if v, err := Version(t.Context(), bin); err != nil || v != "2.1.400" {
		t.Fatalf("Version = %q, %v", v, err)
	}
}

func TestHeadlessPromptAllowAndEnd(t *testing.T) {
	sc := streamtest.ClaudeScenario{Commands: []string{"review", "doctor"}, Hidden: []string{"doctor"}, Turns: map[string][]streamtest.FakeStep{
		"push it": {{Tool: "Bash", ID: "toolu_1", Input: json.RawMessage(`{"command":"git push"}`), Ask: true}, {Text: "pushed"}},
	}}
	h, outs, run := startFake(t, sc)
	if err := h.Send("push it"); err != nil {
		t.Fatal(err)
	}
	if o := waitKind(t, outs, OutInit); o.Init.Version != streamtest.FakeClaudeVersion || len(o.Init.Commands) != 1 || o.Init.Commands[0].Name != "review" {
		t.Fatalf("init %+v", o.Init)
	}
	waitKind(t, outs, OutReplay)
	p := waitKind(t, outs, OutPermission).Permission
	if p.Tool != "Bash" || p.Summary != "git push" {
		t.Fatalf("permission %+v", p)
	}
	if err := h.Allow(p.RequestID, p.Input); err != nil {
		t.Fatal(err)
	}
	if r := waitKind(t, outs, OutResult).Result; r.Reason != "completed" {
		t.Fatalf("result %+v", r)
	}
	if err := h.End(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := h.Err(); err != nil {
		t.Fatalf("exit: %v", err)
	}
	var answer map[string]any
	for _, m := range run.StdinLines(t) {
		if m["type"] == "control_response" {
			response, _ := m["response"].(map[string]any)     //nolint:errcheck // checked below
			answer, _ = response["response"].(map[string]any) //nolint:errcheck // checked below
		}
	}
	if answer["behavior"] != "allow" || answer["updatedPermissions"] != nil {
		t.Fatalf("answer %v: allow, never a settings suggestion", answer)
	}
}

func TestHeadlessInterruptEndsTheTurn(t *testing.T) {
	h, outs, _ := startFake(t, streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{
		"wait": {{Tool: "Bash", ID: "toolu_2", Input: json.RawMessage(`{"command":"sleep 30"}`), Block: true}},
	}})
	if err := h.Send("wait"); err != nil {
		t.Fatal(err)
	}
	waitKind(t, outs, OutMessage)
	if err := h.Interrupt(); err != nil {
		t.Fatal(err)
	}
	if r := waitKind(t, outs, OutResult).Result; r.Reason != "interrupted" {
		t.Fatalf("result %+v, want interrupted", r)
	}
}

// End during a turn interrupts it, waits for its result, then closes stdin.
func TestHeadlessEndMidTurn(t *testing.T) {
	h, outs, run := startFake(t, streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{
		"wait": {{Tool: "Bash", ID: "toolu_3", Block: true}},
	}})
	if err := h.Send("wait"); err != nil {
		t.Fatal(err)
	}
	waitKind(t, outs, OutMessage)
	if err := h.End(t.Context()); err != nil {
		t.Fatal(err)
	}
	if code := h.ExitCode(); code != 0 {
		t.Fatalf("exit code %d, want 0 (stdin closed after the result)", code)
	}
	var kinds []string
	for _, m := range run.StdinLines(t) {
		kinds = append(kinds, fmt.Sprint(m["type"]))
	}
	if fmt.Sprint(kinds) != "[user control_request]" {
		t.Fatalf("stdin %v, want the prompt then the interrupt", kinds)
	}
}

func TestHeadlessCrashKeepsTheLastStderrLine(t *testing.T) {
	h, _, _ := startFake(t, streamtest.ClaudeScenario{ExitAtStart: &streamtest.FakeExit{Code: 1, Stderr: "loading\nError: API key revoked\n"}})
	<-h.Done()
	if h.LastStderr() != "Error: API key revoked" || h.ExitCode() != 1 {
		t.Fatalf("last %q code %d", h.LastStderr(), h.ExitCode())
	}
}

func TestHeadlessNudgesOnEveryLine(t *testing.T) {
	nudge := make(chan struct{}, 1)
	dir := streamtest.Checkout(t)
	streamtest.ConsoleClaude(t, dir, "http://127.0.0.1:1", streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{"*": {{Text: "hi"}}}})
	bin, err := exec.LookPath("claude")
	if err != nil {
		t.Fatal(err)
	}
	h, err := StartHeadless(HeadlessConfig{Bin: bin, Args: HeadlessArgs(headlessID, false, nil), Dir: dir, Nudge: nudge}, func(Output) {})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := h.Stop(); err != nil {
			t.Error(err)
		}
		<-h.Done()
	})
	if err := h.Send("hello"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-nudge:
	case <-time.After(10 * time.Second):
		t.Fatal("no nudge")
	}
}
