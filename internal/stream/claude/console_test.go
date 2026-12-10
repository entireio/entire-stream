//nolint:goconst // the tests' literal inputs and outputs, as written
package claude

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"unicode"

	agent "github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/stream/console"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// The console takes a lone --resume <session-id> as the session and passes
// the rest to claude after the driver's flags; the options the driver owns
// are refused, with how to resume instead.
func TestConsoleArgs(t *testing.T) {
	t.Parallel()
	const id = "6f1c2a8e-4b3d-4e5f-9a7b-1c2d3e4f5a6b"
	for _, tc := range []struct {
		args       []string
		resume     string
		rest       []string
		refusedFor string // the error's start; "" when accepted
	}{
		{nil, "", nil, ""},
		{[]string{"--model", "haiku", "--permission-mode", "auto"}, "", []string{"--model", "haiku", "--permission-mode", "auto"}, ""},
		{[]string{"--dangerously-skip-permissions"}, "", []string{"--dangerously-skip-permissions"}, ""},
		{[]string{"--resume", id}, id, nil, ""},
		{[]string{"--model", "haiku", "--resume=" + id}, id, []string{"--model", "haiku"}, ""},
		{[]string{"-r", id, "--", "-p"}, id, []string{"--", "-p"}, ""}, // after --: claude's, unread
		{[]string{"-p"}, "", nil, "-p:"},
		{[]string{"--output-format", "json"}, "", nil, "--output-format:"},
		{[]string{"--permission-prompt-tool", "mcp__x"}, "", nil, "--permission-prompt-tool:"},
		{[]string{"--continue"}, "", nil, "--continue:"},
		{[]string{"--session-id", id}, "", nil, "--session-id:"},
		{[]string{"--resume", id, "--fork-session"}, "", nil, "--resume:"},
		{[]string{"-pc"}, "", nil, "-p:"}, // a cluster of short flags, as the first refused alone
		{[]string{"-vc"}, "", nil, "-c:"},
		{[]string{"-r" + id}, "", nil, "-r:"},
		{[]string{"--resume", "../x"}, "", nil, `--resume "../x" is not a session ID; resume a session in the console with entire stream claude:<session-id> --console`},
		{[]string{"--resume=not-a-uuid\x1b"}, "", nil, `--resume "not-a-uuid\x1b" is not a session ID;`},
	} {
		resume, rest, err := consoleArgs(tc.args)
		switch {
		case tc.refusedFor != "":
			if err == nil || !strings.HasPrefix(err.Error(), tc.refusedFor) {
				t.Errorf("consoleArgs(%q) = %v, want a refusal of %s", tc.args, err, tc.refusedFor)
			}
		case err != nil || resume != tc.resume || !slices.Equal(rest, tc.rest):
			t.Errorf("consoleArgs(%q) = %q, %q, %v; want %q, %q", tc.args, resume, rest, err, tc.resume, tc.rest)
		}
	}
	_, _, alone := consoleArgs([]string{"-p"})
	if _, _, err := consoleArgs([]string{"--model", "haiku", "-pc"}); err == nil || err.Error() != alone.Error() {
		t.Errorf("-pc: %v, want -p's refusal: %v", err, alone)
	}
	_, _, err := consoleArgs([]string{"--resume", id, "--fork-session"})
	if !strings.Contains(err.Error(), "entire stream claude:"+id+" --console") {
		t.Errorf("the refusal doesn't say how to resume: %v", err)
	}
}

// The headless Claude's output in the console's terms.
func TestReport(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		in   agent.Output
		want console.Report
	}{
		{agent.Output{Kind: agent.OutInit, Init: agent.Init{Version: "2.1.3", PermissionMode: "auto", Model: "opus"}},
			console.Report{Kind: console.ReportTurnStart, Version: "2.1.3", PermissionMode: "auto", Model: "opus"}},
		{agent.Output{Kind: agent.OutMessage, Message: agent.Message{Role: "assistant", Parent: "tu1", Blocks: []agent.Block{
			{Kind: agent.BlockText, Text: "hi"}, {Kind: agent.BlockToolUse, Tool: "Bash", ToolUseID: "tu2", Input: json.RawMessage(`{"command":"ls"}`)}}}},
			console.Report{Kind: console.ReportMessage, Message: console.Message{Role: "assistant", Parent: "tu1", Parts: []console.Part{
				{Kind: console.PartText, Text: "hi"}, {Kind: console.PartToolUse, Tool: "Bash", Summary: "ls", ID: "tu2"}}}}},
		{agent.Output{Kind: agent.OutPermission, Permission: agent.Permission{RequestID: "r1", Tool: "Bash", Summary: "ls", SubagentID: "a1", Subagent: "review"}},
			console.Report{Kind: console.ReportPermission, Permission: console.Permission{RequestID: "r1", Tool: "Bash", Summary: "ls", SubagentID: "a1", Subagent: "review"}}},
		{agent.Output{Kind: agent.OutTasks, Tasks: []agent.Task{{ID: "b1", Description: "npm run dev"}}},
			console.Report{Kind: console.ReportTasks, Tasks: []console.Task{{ID: "b1", Command: "npm run dev"}}}},
		{agent.Output{Kind: agent.OutResult, Result: agent.Result{Reason: "interrupted"}},
			console.Report{Kind: console.ReportTurnEnd, Reason: console.TurnInterrupted}},
		{agent.Output{Kind: agent.OutLocal, Text: "Total cost: $0"}, console.Report{Kind: console.ReportOutput, Text: "Total cost: $0"}},
		{agent.Output{Kind: agent.OutSubagents, Subagents: []agent.Subagent{{ID: "a1", Description: "review", Type: "general-purpose", ToolUseID: "tu1"}}},
			console.Report{Kind: console.ReportSubagents, Subagents: []console.Subagent{{ID: "a1", Description: "review", Type: "general-purpose", ToolUseID: "tu1"}}}},
	} {
		got, ok := report(tc.in)
		if !ok || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("report(%#v) = %#v, want %#v", tc.in, got, tc.want)
		}
	}
}

// Arguments beside a session whose console host runs here have nobody to go
// to: refused with the way that works, not dropped or a second Claude.
func TestRefuseExtraArgs(t *testing.T) {
	t.Parallel()
	const id = "11111111-2222-4333-8444-555555555555"
	runs := func(string) bool { return true }
	none := func(string) bool { return false }
	if err := refuseExtraArgs(id, []string{"--model", "haiku"}, runs); err == nil ||
		!strings.Contains(err.Error(), "entire stream claude:"+id+" --console` alone") {
		t.Fatalf("a host runs here, extra args: %v", err)
	}
	for name, c := range map[string]struct {
		resume string
		rest   []string
		runs   func(string) bool
	}{
		"no host here":     {id, []string{"--model", "haiku"}, none},
		"the session only": {id, nil, runs},
		"a new session":    {"", []string{"--model", "haiku"}, runs},
	} {
		if err := refuseExtraArgs(c.resume, c.rest, c.runs); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// A plain claude:<id> (no --console) never looks for a console host: no
// console folder appears (e2e.TestPlainResumeDoesNotAttach: it doesn't
// attach to a host that runs).
func TestPlainResumeCreatesNoConsoleFolder(t *testing.T) {
	const id = "11111111-2222-4333-8444-555555555555"
	dir := streamtest.Checkout(t)
	run := t.TempDir()
	for _, name := range []string{"TMPDIR", "TMP", "TEMP", "XDG_RUNTIME_DIR"} {
		t.Setenv(name, run)
	}
	claudeEnv(t, dir, streamtest.Script(t, "claude", "exit 0\n"))
	if err := Run(t.Context(), []string{"--", "--resume", id}, strings.NewReader(""), io.Discard, io.Discard); err != nil {
		t.Fatal(err)
	}
	if made, err := filepath.Glob(filepath.Join(run, "entire-stream*")); err != nil || len(made) != 0 {
		t.Fatalf("the plain resume made %q (%v)", made, err)
	}
}

// Where the console can't check who connects to its socket, --console is
// refused with the reason before anything starts: claude never runs and no
// console folder (socket, host) appears.
func TestConsoleRefusedWithoutPeerCheck(t *testing.T) {
	dir := streamtest.Checkout(t)
	run := t.TempDir()
	for _, name := range []string{"TMPDIR", "TMP", "TEMP", "XDG_RUNTIME_DIR"} {
		t.Setenv(name, run)
	}
	ran := filepath.Join(t.TempDir(), "claude-ran")
	claudeEnv(t, dir, streamtest.Script(t, "claude", "touch '"+ran+"'\nexit 0\n"))
	refusal := errors.New("--console isn't supported on plan9 yet: it can't check who connects to its socket")
	old := consoleSupported
	consoleSupported = func() error { return refusal }
	t.Cleanup(func() { consoleSupported = old })

	var out, errout bytes.Buffer
	err := Run(t.Context(), []string{"--console"}, strings.NewReader(""), &out, &errout)
	if !errors.Is(err, refusal) {
		t.Fatalf("Run(--console) = %v, want %v", err, refusal)
	}
	if _, err := os.Stat(ran); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("claude ran (%v)", err)
	}
	if made, err := filepath.Glob(filepath.Join(run, "entire-stream*")); err != nil || len(made) != 0 {
		t.Fatalf("the refused console made %q (%v)", made, err)
	}
	if out.Len() != 0 || errout.Len() != 0 {
		t.Fatalf("the refused console printed %q / %q", out.String(), errout.String())
	}
}

// The page may only send explicitly allowlisted slash commands (/compact,
// /cost, /model; /exit ends the session). Setup- or permission-changing
// commands and any unknown slash commands are refused fail-closed.
func TestPageAllowedCommands(t *testing.T) {
	t.Parallel()
	for _, cmd := range pageAllowedCommands {
		if cmd != strings.ToLower(cmd) || !strings.HasPrefix(cmd, "/") || len(cmd) < 2 ||
			strings.ContainsFunc(cmd, func(r rune) bool { return unicode.IsSpace(r) || r == '\ufeff' }) {
			t.Errorf("%q can't match a typed command", cmd)
		}
		if refusedCommands[cmd] != "" {
			t.Errorf("%s is in both refusedCommands and pageAllowedCommands", cmd)
		}
	}
	for _, cmd := range []string{"/compact", "/cost", "/model"} {
		if !slices.Contains(pageAllowedCommands, cmd) {
			t.Errorf("%s is not in pageAllowedCommands", cmd)
		}
	}
	for _, cmd := range []string{"/add-dir", "/config", "/settings", "/mcp", "/hooks", "/login", "/logout",
		"/permissions", "/allowed-tools", "/resume", "/plugin", "/plugins", "/agents", "/statusline", "/clear"} {
		if slices.Contains(pageAllowedCommands, cmd) {
			t.Errorf("%s must not be in pageAllowedCommands", cmd)
		}
	}
}
