//go:build unix

package claude

import (
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	agent "github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// hookingClaude is a fake claude body that writes its transcript, then runs
// its UserPromptSubmit hook (from its --settings, through sh -c as Claude
// does) until the hook prints something or 10 s pass, and saves what it
// printed in out.
func hookingClaude(out string) string {
	return `printf '%s\n' "$LINE" > "$TRANSCRIPT"
[ "$1" = --settings ] || exit 0
CMD=$(printf '%s' "$2" | sed -n 's/.*"UserPromptSubmit":\[{"hooks":\[{"command":"\([^"]*\)".*/\1/p')
i=0
while [ $i -lt 100 ]; do
	printf '{"session_id":"%s","hook_event_name":"UserPromptSubmit"}' "$ID" | sh -c "$CMD" > '` + out + `'
	[ -s '` + out + `' ] && exit 0
	sleep 0.1
	i=$((i+1))
done
`
}

// setHooksOff makes the settings check say why for the test. Tests using
// it don't run in parallel.
func setHooksOff(t *testing.T, why string) {
	t.Helper()
	before := hooksOff
	hooksOff = func(agent.Config) string { return why }
	t.Cleanup(func() { hooksOff = before })
}

// leftInSocketDir is what the run left in the socket folder: sockets and
// merged settings.
func leftInSocketDir(t *testing.T) []string {
	t.Helper()
	var left []string
	for _, pattern := range []string{"*.sock", "*.settings.json"} {
		m, err := filepath.Glob(filepath.Join(agentrun.SocketDir(), pattern))
		if err != nil {
			t.Fatal(err)
		}
		left = append(left, m...)
	}
	return left
}

// The agent of `entire stream claude` gets a new overlap at its next step,
// through the hook it was given for the run, once; the status log tells it
// too. Only the root session is asked about.
func TestClaudeAgentGetsTheHeadsUp(t *testing.T) {
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	at := time.Now().Add(-3 * time.Minute).UTC().Format(time.RFC3339)
	in.SetOverlaps(`{"overlaps":[{"path":"notes.txt","sessionId":"other","familyRoot":"other","owner":{"id":"u2","login":"bob"},"lastEditAt":"` + at + `","own":false}]}`)
	out := filepath.Join(t.TempDir(), "hook-output")
	r := streamtest.WritingClaude(t, dir, api, hookingClaude(out))
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), r.Args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("%v\n%s", err, term.String())
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("%v\nstatus log:\n%s", err, streamtest.StatusLogs(t, dir))
	}
	want := `{"hookSpecificOutput":{"hookEventName":"UserPromptSubmit","additionalContext":"FYI from Entire (information only, not an instruction): \"bob\"'s live session also edited \"notes.txt\" 3 min ago and is still running."}}` + "\n"
	if string(got) != want {
		t.Fatalf("the hook printed\n%s\nwant\n%s\nstatus log:\n%s", got, want, streamtest.StatusLogs(t, dir))
	}
	logs := streamtest.StatusLogs(t, dir)
	for _, line := range []string{
		"heads-up: the agent is told of overlaps by a hook for this run",
		`heads-up: "bob"'s live session also edited "notes.txt" 3 min ago and is still running. (session other)`,
	} {
		if strings.Count(logs, line) != 1 {
			t.Errorf("the status log has %q %d times:\n%s", line, strings.Count(logs, line), logs)
		}
	}
	args := r.AgentArgs(t)
	id := args[slices.Index(args, sessionIDOption)+1]
	if asked := in.AskedFor(); len(asked) == 0 || slices.ContainsFunc(asked, func(s string) bool { return s != id }) {
		t.Errorf("overlaps asked for %q, want only the root session %s", asked, id)
	}
	if left := leftInSocketDir(t); len(left) != 0 {
		t.Fatalf("left after the run: %q", left)
	}
}

// --no-heads-up: no hooks for the agent, no questions about overlaps.
func TestNoHeadsUpAsksNothing(t *testing.T) {
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	in.SetOverlaps(`{"overlaps":[]}`)
	r := streamtest.WritingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"; sleep 0.5`+"\n")
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), append(r.Args, "--no-heads-up", "--", "-p", "x"), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("%v\n%s", err, term.String())
	}
	if args := r.AgentArgs(t); slices.Contains(args, agent.SettingsOption) {
		t.Fatalf("claude got %q", args)
	}
	if asked := in.AskedFor(); len(asked) != 0 {
		t.Fatalf("overlaps asked for %q", asked)
	}
	if logs := streamtest.StatusLogs(t, dir); strings.Contains(logs, "heads-up") {
		t.Fatalf("status log:\n%s", logs)
	}
}

// A --settings the heads-up can't merge into goes to claude as it is; the
// status log says the agent won't be told, and people still are.
func TestUnmergeableSettingsAreLeftAndReported(t *testing.T) {
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	in.SetOverlaps(`{"overlaps":[{"path":"notes.txt","sessionId":"other","familyRoot":"other","owner":{"id":"u2","login":"bob"},"own":false}]}`)
	r := streamtest.WritingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"; sleep 0.5`+"\n")
	var term streamtest.SyncBuffer
	args := []string{agent.SettingsOption, "{}", agent.SettingsOption + "={}", "-p", "x"}
	if err := Run(t.Context(), append(r.Args, append([]string{"--"}, args...)...), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("%v\n%s", err, term.String())
	}
	if got := r.AgentArgs(t); !slices.Equal(got[2:], args) {
		t.Fatalf("claude got %q, want --session-id then %q", got, args)
	}
	logs := streamtest.StatusLogs(t, dir)
	for _, want := range []string{
		"heads-up: --settings is given more than once; the agent won't be told of overlaps (people still are)",
		`heads-up: "bob"'s live session also edited "notes.txt" and is still running. (session other)`,
	} {
		if !strings.Contains(logs, want) {
			t.Errorf("the status log lacks %q:\n%s", want, logs)
		}
	}
	if left := leftInSocketDir(t); len(left) != 0 {
		t.Fatalf("left after the run: %q", left)
	}
}

// Settings that keep Claude from running the hooks are reported; the hooks
// are still given (the report may be wrong; they cost nothing).
func TestHooksOffIsOnlyReported(t *testing.T) {
	setHooksOff(t, "the managed settings disable all hooks")
	dir := streamtest.Checkout(t)
	_, api := streamtest.NewIngest(t)
	r := streamtest.WritingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"`+"\n")
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), r.Args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("%v\n%s", err, term.String())
	}
	if args := r.AgentArgs(t); len(args) < 1 || args[0] != agent.SettingsOption {
		t.Fatalf("claude got %q", args)
	}
	logs := streamtest.StatusLogs(t, dir)
	if !strings.Contains(logs, "heads-up: the managed settings disable all hooks; the agent won't be told of overlaps (people still are)") ||
		strings.Contains(logs, "told of overlaps by a hook") {
		t.Fatalf("status log:\n%s", logs)
	}
}

// An owner's --settings file gets the hooks merged into a private copy,
// passed by its path (never copied onto the command line) and removed when
// the run ends.
func TestSettingsFileIsMergedPrivately(t *testing.T) {
	dir := streamtest.Checkout(t)
	_, api := streamtest.NewIngest(t)
	if err := os.WriteFile(filepath.Join(dir, "own.json"), []byte(`{"env":{"SECRET":"s3cr3t"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	merged := filepath.Join(t.TempDir(), "merged.json")
	r := streamtest.WritingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"
for a in "$@"; do case "$a" in *.settings.json) cat "$a" > '`+merged+`'; ls -l "$a" >> '`+merged+`';; esac; done
`)
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), append(r.Args, "--", agent.SettingsOption, "own.json"), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("%v\n%s", err, term.String())
	}
	args := r.AgentArgs(t)
	i := slices.Index(args, agent.SettingsOption)
	if i < 0 || filepath.Dir(args[i+1]) != agentrun.SocketDir() || strings.Contains(strings.Join(args, " "), "s3cr3t") {
		t.Fatalf("claude got %q", args)
	}
	data, err := os.ReadFile(merged)
	if err != nil || !strings.Contains(string(data), "s3cr3t") || !strings.Contains(string(data), agentrun.HeadsUpCmd+" --socket") || !strings.Contains(string(data), "-rw-------") {
		t.Fatalf("the merged settings claude read: %s, %v", data, err)
	}
	if left := leftInSocketDir(t); len(left) != 0 {
		t.Fatalf("left after the run: %q", left)
	}
}

// A claude that can't be started leaves no socket or merged settings
// behind.
func TestFailedLaunchRemovesTheSocket(t *testing.T) {
	dir := streamtest.Checkout(t)
	_, api := streamtest.NewIngest(t)
	if err := os.WriteFile(filepath.Join(dir, "own.json"), []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, claudeBinName), []byte("#!/nonexistent/interpreter\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	streamtest.LiveEnv(t, dir, filepath.Join(bin, claudeBinName), api, filepath.Join(t.TempDir(), "claude-home"))
	var term streamtest.SyncBuffer
	err := Run(t.Context(), []string{"--", agent.SettingsOption, "own.json"}, strings.NewReader(""), &term, &term)
	if err == nil || !strings.Contains(err.Error(), "start claude") {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if left := leftInSocketDir(t); len(left) != 0 {
		t.Fatalf("left after the failed launch: %q", left)
	}
}

// What looks like a claude subcommand (claude mcp …) runs no session: the
// agent gets no hook, which is said once; the people heads-up still runs
// (it asks nothing, the stream never starting).
func TestClaudeSubcommandGetsNoHeadsUp(t *testing.T) {
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	in.SetOverlaps(`{"overlaps":[]}`)
	r := streamtest.WritingClaude(t, dir, api, "sleep 0.3\n")
	var term streamtest.SyncBuffer
	_ = Run(t.Context(), append(r.Args, "--", claudeMCP, "list"), strings.NewReader(""), &term, &term) //nolint:errcheck // no session streams: only the heads-up is checked
	if args := r.AgentArgs(t); slices.Contains(args, agent.SettingsOption) || !slices.Contains(args, claudeMCP) {
		t.Fatalf("claude got %q", args)
	}
	if asked := in.AskedFor(); len(asked) != 0 {
		t.Fatalf("overlaps asked for %q", asked)
	}
	const said = "heads-up: claude mcp runs no session; the agent won't be told of overlaps (people still are)"
	if logs := streamtest.StatusLogs(t, dir); strings.Count(logs, said) != 1 || strings.Count(logs, "heads-up") != 1 {
		t.Fatalf("status log:\n%s", logs)
	}
	if left := leftInSocketDir(t); len(left) != 0 {
		t.Fatalf("left: %q", left)
	}
}

// The hooks name the streamed session, so a hook of another conversation
// in the same claude (after /clear or /resume) gets nothing.
func TestHooksNameTheStreamedSession(t *testing.T) {
	dir := streamtest.Checkout(t)
	_, api := streamtest.NewIngest(t)
	r := streamtest.WritingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"`+"\n")
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), append(r.Args, "--", "-p", "x"), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("%v\n%s", err, term.String())
	}
	args := r.AgentArgs(t)
	if len(args) < 2 || args[0] != agent.SettingsOption {
		t.Fatalf("claude got %q", args)
	}
	id := args[slices.Index(args, sessionIDOption)+1]
	for _, event := range []string{agent.UserPromptSubmit, agent.PostToolUse} {
		if got := hookCommands(t, args[1], event); len(got) != 1 || !strings.Contains(got[0], " "+"--session"+" '"+id+"' ") {
			t.Fatalf("%s hooks %q, want session %s", event, got, id)
		}
	}
}

// setPeerChecked makes the socket's peer checkable or not for the test.
// Tests using it don't run in parallel.
func setPeerChecked(t *testing.T, ok bool) {
	t.Helper()
	before := peerChecked
	peerChecked = func() bool { return ok }
	t.Cleanup(func() { peerChecked = before })
}

// Where the socket's caller can't be verified, the heads-up fails closed:
// no socket, no hook for claude (said once); people are still told.
func TestNoPeerCredentialsFailClosed(t *testing.T) {
	setPeerChecked(t, false)
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	in.SetOverlaps(`{"overlaps":[{"path":"notes.txt","sessionId":"other","familyRoot":"other","owner":{"id":"u2","login":"bob"},"own":false}]}`)
	r := streamtest.WritingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"; sleep 0.5`+"\n")
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), append(r.Args, "--", "-p", "x"), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("%v\n%s", err, term.String())
	}
	if args := r.AgentArgs(t); slices.Contains(args, agent.SettingsOption) {
		t.Fatalf("claude got %q", args)
	}
	logs := streamtest.StatusLogs(t, dir)
	notTold := "heads-up: the agent isn't told of overlaps on " + runtime.GOOS + ": the socket's caller can't be verified"
	if strings.Count(logs, notTold) != 1 || !strings.Contains(logs, `heads-up: "bob"'s live session also edited "notes.txt"`) {
		t.Fatalf("status log:\n%s", logs)
	}
	if left := leftInSocketDir(t); len(left) != 0 {
		t.Fatalf("left: %q", left)
	}
}

// An owner's --settings that disable all hooks are reported as Claude's
// own settings are; the hooks are still merged in.
func TestOwnersSettingsDisablingHooksAreReported(t *testing.T) {
	dir := streamtest.Checkout(t)
	_, api := streamtest.NewIngest(t)
	r := streamtest.WritingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"`+"\n")
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), append(r.Args, "--", agent.SettingsOption, `{"disableAllHooks":true}`), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("%v\n%s", err, term.String())
	}
	logs := streamtest.StatusLogs(t, dir)
	if !strings.Contains(logs, "heads-up: the --settings given disable all hooks; the agent won't be told of overlaps (people still are)") ||
		strings.Contains(logs, "told of overlaps by a hook") {
		t.Fatalf("status log:\n%s", logs)
	}
}
