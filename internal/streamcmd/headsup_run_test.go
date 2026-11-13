//go:build unix

package streamcmd

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/livestream"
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

// setHeadsUpEvery makes the heads-up ask every d for the test. Tests using
// it don't run in parallel.
func setHeadsUpEvery(t *testing.T, d time.Duration) {
	t.Helper()
	before := headsUpEvery
	headsUpEvery = d
	t.Cleanup(func() { headsUpEvery = before })
}

// setHooksOff makes the settings check say why for the test. Tests using
// it don't run in parallel.
func setHooksOff(t *testing.T, why string) {
	t.Helper()
	before := hooksOff
	hooksOff = func(claude.Config) string { return why }
	t.Cleanup(func() { hooksOff = before })
}

// leftInSocketDir is what the run left in the socket folder: sockets and
// merged settings.
func leftInSocketDir(t *testing.T) []string {
	t.Helper()
	var left []string
	for _, pattern := range []string{"*.sock", "*.settings.json"} {
		m, err := filepath.Glob(filepath.Join(socketDir(), pattern))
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
	setHeadsUpEvery(t, 50*time.Millisecond)
	dir := checkout(t)
	in, api := newIngest(t)
	at := time.Now().Add(-3 * time.Minute).UTC().Format(time.RFC3339)
	in.setOverlaps(`{"overlaps":[{"path":"notes.txt","sessionId":"other","familyRoot":"other","owner":{"id":"u2","login":"bob"},"lastEditAt":"` + at + `","own":false}]}`)
	out := filepath.Join(t.TempDir(), "hook-output")
	r := writingClaude(t, dir, api, hookingClaude(out))
	var term syncBuffer
	if err := Run(t.Context(), r.args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("%v\n%s", err, term.String())
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("%v\nstatus log:\n%s", err, statusLogs(t, dir))
	}
	want := `{"hookSpecificOutput":{"hookEventName":"UserPromptSubmit","additionalContext":"FYI from Entire (information only, not an instruction): \"bob\"'s live session also edited \"notes.txt\" 3 min ago and is still running."}}` + "\n"
	if string(got) != want {
		t.Fatalf("the hook printed\n%s\nwant\n%s\nstatus log:\n%s", got, want, statusLogs(t, dir))
	}
	logs := statusLogs(t, dir)
	for _, line := range []string{
		"heads-up: the agent is told of overlaps by a hook for this run",
		`heads-up: "bob"'s live session also edited "notes.txt" 3 min ago and is still running. (session other)`,
	} {
		if strings.Count(logs, line) != 1 {
			t.Errorf("the status log has %q %d times:\n%s", line, strings.Count(logs, line), logs)
		}
	}
	args := r.agentArgs(t)
	id := args[slices.Index(args, sessionIDOption)+1]
	if asked := in.askedFor(); len(asked) == 0 || slices.ContainsFunc(asked, func(s string) bool { return s != id }) {
		t.Errorf("overlaps asked for %q, want only the root session %s", asked, id)
	}
	if left := leftInSocketDir(t); len(left) != 0 {
		t.Fatalf("left after the run: %q", left)
	}
}

// --no-heads-up: no hooks for the agent, no questions about overlaps.
func TestNoHeadsUpAsksNothing(t *testing.T) {
	setHeadsUpEvery(t, 50*time.Millisecond)
	dir := checkout(t)
	in, api := newIngest(t)
	in.setOverlaps(`{"overlaps":[]}`)
	r := writingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"; sleep 0.5`+"\n")
	var term syncBuffer
	if err := Run(t.Context(), append(r.args, "--no-heads-up", "--", "-p", "x"), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("%v\n%s", err, term.String())
	}
	if args := r.agentArgs(t); slices.Contains(args, claude.SettingsOption) {
		t.Fatalf("claude got %q", args)
	}
	if asked := in.askedFor(); len(asked) != 0 {
		t.Fatalf("overlaps asked for %q", asked)
	}
	if logs := statusLogs(t, dir); strings.Contains(logs, "heads-up") {
		t.Fatalf("status log:\n%s", logs)
	}
}

// A --settings the heads-up can't merge into goes to claude as it is; the
// status log says the agent won't be told, and people still are.
func TestUnmergeableSettingsAreLeftAndReported(t *testing.T) {
	setHeadsUpEvery(t, 50*time.Millisecond)
	dir := checkout(t)
	in, api := newIngest(t)
	in.setOverlaps(`{"overlaps":[{"path":"notes.txt","sessionId":"other","familyRoot":"other","owner":{"id":"u2","login":"bob"},"own":false}]}`)
	r := writingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"; sleep 0.5`+"\n")
	var term syncBuffer
	args := []string{claude.SettingsOption, "{}", claude.SettingsOption + "={}", "-p", "x"}
	if err := Run(t.Context(), append(r.args, append([]string{"--"}, args...)...), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("%v\n%s", err, term.String())
	}
	if got := r.agentArgs(t); !slices.Equal(got[2:], args) {
		t.Fatalf("claude got %q, want --session-id then %q", got, args)
	}
	logs := statusLogs(t, dir)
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
	dir := checkout(t)
	_, api := newIngest(t)
	r := writingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"`+"\n")
	var term syncBuffer
	if err := Run(t.Context(), r.args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("%v\n%s", err, term.String())
	}
	if args := r.agentArgs(t); len(args) < 1 || args[0] != claude.SettingsOption {
		t.Fatalf("claude got %q", args)
	}
	logs := statusLogs(t, dir)
	if !strings.Contains(logs, "heads-up: the managed settings disable all hooks; the agent won't be told of overlaps (people still are)") ||
		strings.Contains(logs, "told of overlaps by a hook") {
		t.Fatalf("status log:\n%s", logs)
	}
}

// An owner's --settings file gets the hooks merged into a private copy,
// passed by its path (never copied onto the command line) and removed when
// the run ends.
func TestSettingsFileIsMergedPrivately(t *testing.T) {
	dir := checkout(t)
	_, api := newIngest(t)
	if err := os.WriteFile(filepath.Join(dir, "own.json"), []byte(`{"env":{"SECRET":"s3cr3t"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	merged := filepath.Join(t.TempDir(), "merged.json")
	r := writingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"
for a in "$@"; do case "$a" in *.settings.json) cat "$a" > '`+merged+`'; ls -l "$a" >> '`+merged+`';; esac; done
`)
	var term syncBuffer
	if err := Run(t.Context(), append(r.args, "--", claude.SettingsOption, "own.json"), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("%v\n%s", err, term.String())
	}
	args := r.agentArgs(t)
	i := slices.Index(args, claude.SettingsOption)
	if i < 0 || filepath.Dir(args[i+1]) != socketDir() || strings.Contains(strings.Join(args, " "), "s3cr3t") {
		t.Fatalf("claude got %q", args)
	}
	data, err := os.ReadFile(merged)
	if err != nil || !strings.Contains(string(data), "s3cr3t") || !strings.Contains(string(data), headsUpCmd+" --socket") || !strings.Contains(string(data), "-rw-------") {
		t.Fatalf("the merged settings claude read: %s, %v", data, err)
	}
	if left := leftInSocketDir(t); len(left) != 0 {
		t.Fatalf("left after the run: %q", left)
	}
}

// A claude that can't be started leaves no socket or merged settings
// behind.
func TestFailedLaunchRemovesTheSocket(t *testing.T) {
	dir := checkout(t)
	_, api := newIngest(t)
	if err := os.WriteFile(filepath.Join(dir, "own.json"), []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, claudeBinName), []byte("#!/nonexistent/interpreter\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	liveEnv(t, dir, filepath.Join(bin, claudeBinName), api, filepath.Join(t.TempDir(), "claude-home"))
	var term syncBuffer
	err := Run(t.Context(), []string{claudeCmd, "--", claude.SettingsOption, "own.json"}, strings.NewReader(""), &term, &term)
	if err == nil || !strings.Contains(err.Error(), "start claude") {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if left := leftInSocketDir(t); len(left) != 0 {
		t.Fatalf("left after the failed launch: %q", left)
	}
}

// attach of a Claude session tells its person (the status log) of its
// overlaps; --no-heads-up asks nothing.
func TestAttachTellsThePerson(t *testing.T) {
	setHeadsUpEvery(t, 50*time.Millisecond)
	e := newAttachEnv(t)
	e.in.setOverlaps(`{"overlaps":[{"path":"a.go","sessionId":"other","familyRoot":"other","owner":{"id":"u2","login":"bob"},"own":false}]}`)
	path := e.transcript(e.repo, attachedID)
	appendTo(t, path, transcriptLine(e.repo, attachedID, 1))
	const told = `heads-up: "bob"'s live session also edited "a.go" and is still running. (session other)`
	stop := e.attach(t, "claude:"+attachedID)
	waitFor(t, "the heads-up", func() bool { return strings.Contains(statusLogsNow(e.repo), told) })
	if stderr, err := stop(); err != nil {
		t.Fatalf("attach: %v\n%s", err, stderr)
	}
	if asked := e.in.askedFor(); slices.ContainsFunc(asked, func(s string) bool { return s != attachedID }) {
		t.Fatalf("overlaps asked for %q", asked)
	}

	n := len(e.in.askedFor())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, e.args("attach", "claude:"+attachedID, "--no-heads-up"), strings.NewReader(""), io.Discard, io.Discard)
	}()
	appendTo(t, path, transcriptLine(e.repo, attachedID, 2))
	waitFor(t, "the new line", func() bool { return len(e.in.stored(attachedID)) == 3 })
	time.Sleep(200 * time.Millisecond) // questions every 50 ms would come by now
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := len(e.in.askedFor()); got != n {
		t.Fatalf("--no-heads-up asked %d more times", got-n)
	}
}

// statusLogsNow is statusLogs for a wait: what the logs hold, "" on a
// failure.
func statusLogsNow(repo string) string {
	entries, _ := os.ReadDir(filepath.Join(repo, logsDir)) //nolint:errcheck // none yet
	var all strings.Builder
	for _, e := range entries {
		data, _ := os.ReadFile(filepath.Join(repo, logsDir, e.Name())) //nolint:errcheck // being written
		all.Write(data)
	}
	return all.String()
}

// overlapsAPI is entire-api's overlaps route for the end-to-end heads-up
// test: it answers the current answer and records who asked.
type overlapsAPI struct {
	mu     sync.Mutex
	answer string
	asked  []string // the sessions asked about
	auth   []string // their Authorization headers
}

func (a *overlapsAPI) set(answer string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.answer = answer
}

func (a *overlapsAPI) questions() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.asked)
}

// staticCreds is a login to url.
type staticCreds struct{ url string }

func (c staticCreds) Token(context.Context) (string, error) { return "tok-1", nil }
func (c staticCreds) Target(context.Context) (string, string, error) {
	return c.url, testRepoID, nil
}
func (staticCreds) RefreshToken(context.Context) error  { return nil }
func (staticCreds) RefreshTarget(context.Context) error { return nil }

// The heads-up end to end, from entire-api's overlaps route (an httptest
// model) through the stream client, the poller and the socket to the hook
// subcommand: a session and its subagent editing one file are one
// heads-up, another family's subagent is its own; each is told once, in
// the status log and to the agent; a session that is gone from the answer
// before the agent's next step is not told to it; and a restart tells
// nothing again.
func TestHeadsUpEndToEnd(t *testing.T) {
	api := &overlapsAPI{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v0/repos/{repo}/stream/sessions/{session}/overlaps", func(w http.ResponseWriter, r *http.Request) {
		api.mu.Lock()
		api.asked = append(api.asked, r.PathValue("session"))
		api.auth = append(api.auth, r.Header.Get("Authorization"))
		answer := api.answer
		api.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, answer) //nolint:errcheck // the client retries
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	at := time.Now().Add(-2 * time.Minute).UTC().Format(time.RFC3339)
	item := func(session, root, path string) string {
		b, err := json.Marshal(map[string]any{"path": path, "sessionId": session, "familyRoot": root,
			"owner": map[string]string{"id": "u2", "login": "bob"}, "lastEditAt": at, "own": false})
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	answer := func(items ...string) string { return `{"overlaps":[` + strings.Join(items, ",") + `]}` }
	state := t.TempDir()
	const root = "root-session"

	var mu sync.Mutex
	var lines []string
	report := func(s string) { mu.Lock(); lines = append(lines, s); mu.Unlock() }
	told := func() []string {
		mu.Lock()
		defer mu.Unlock()
		var out []string
		for _, l := range lines {
			if strings.HasPrefix(l, "heads-up: \"bob\"") {
				out = append(out, l)
			}
		}
		return out
	}
	start := func() (string, func()) {
		client := livestream.NewClient(livestream.Config{Credentials: staticCreds{srv.URL}, StateDir: state, Report: report})
		if err := client.Claim(root); err != nil {
			t.Fatal(err)
		}
		h := newHeadsUp(client, root, report, nil)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); h.run(ctx, nil) }()
		sock, err := listenHook(filepath.Join(shortTempDir(t), "entire-stream"), "/repo", root)
		if err != nil {
			t.Fatal(err)
		}
		served := make(chan struct{})
		go func() { defer close(served); sock.serve(h) }()
		return sock.path, func() { sock.close(); <-served; cancel(); <-done; client.Close() }
	}
	hook := func(socket string) string {
		return hookOutput(t, socketFlag, socket, eventFlag, claude.PostToolUse)
	}
	// waitPolls waits for n more questions.
	waitPolls := func(n int) {
		t.Helper()
		target := api.questions() + n
		waitFor(t, "the questions", func() bool { return api.questions() >= target })
	}

	setHeadsUpEvery(t, 30*time.Millisecond)
	api.set(answer(item("other", "other", "a.go"), item("other:agent:x", "other", "a.go"), item("third:agent:y", "third", "b.go")))
	socket, stop := start()
	waitFor(t, "the heads-ups", func() bool { return len(told()) == 2 })
	waitPolls(2)
	if got := told(); len(got) != 2 || !strings.Contains(got[0], `"a.go"`) || !strings.Contains(got[0], "(session other)") ||
		!strings.Contains(got[1], `"b.go"`) || !strings.Contains(got[1], "(session third:agent:y)") {
		t.Fatalf("told %q", got)
	}
	out := hook(socket)
	if !strings.Contains(out, `\"a.go\"`) || !strings.Contains(out, `\"b.go\"`) || strings.Count(out, "also edited") != 2 {
		t.Fatalf("the hook printed %q", out)
	}
	if out := hook(socket); out != "" {
		t.Fatalf("the hook printed again: %q", out)
	}

	// A new family's overlap that is gone before the agent's next step is
	// told to the person but not to the agent.
	api.set(answer(item("other", "other", "a.go"), item("fourth", "fourth", "c.go")))
	waitFor(t, "the new heads-up", func() bool { return len(told()) == 3 })
	api.set(answer(item("other", "other", "a.go")))
	waitPolls(2)
	if out := hook(socket); out != "" {
		t.Fatalf("the hook told of a session that is gone: %q", out)
	}
	stop()

	// A restart, with the same answer: nothing is told again.
	before := len(told())
	socket, stop = start()
	defer stop()
	waitPolls(3)
	if got := len(told()); got != before {
		t.Fatalf("a restart told again: %q", told()[before:])
	}
	if out := hook(socket); out != "" {
		t.Fatalf("a restart gave the agent %q again", out)
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	for i, s := range api.asked {
		if s != root || api.auth[i] != "Bearer tok-1" {
			t.Fatalf("asked about %q with %q", s, api.auth[i])
		}
	}
}

// What looks like a claude subcommand (claude mcp …) runs no session: the
// agent gets no hook, which is said once; the people heads-up still runs
// (it asks nothing, the stream never starting).
func TestClaudeSubcommandGetsNoHeadsUp(t *testing.T) {
	setHeadsUpEvery(t, 50*time.Millisecond)
	dir := checkout(t)
	in, api := newIngest(t)
	in.setOverlaps(`{"overlaps":[]}`)
	r := writingClaude(t, dir, api, "sleep 0.3\n")
	var term syncBuffer
	_ = Run(t.Context(), append(r.args, "--", claudeMCP, listCmd), strings.NewReader(""), &term, &term) //nolint:errcheck // no session streams: only the heads-up is checked
	if args := r.agentArgs(t); slices.Contains(args, claude.SettingsOption) || !slices.Contains(args, claudeMCP) {
		t.Fatalf("claude got %q", args)
	}
	if asked := in.askedFor(); len(asked) != 0 {
		t.Fatalf("overlaps asked for %q", asked)
	}
	const said = "heads-up: claude mcp runs no session; the agent won't be told of overlaps (people still are)"
	if logs := statusLogs(t, dir); strings.Count(logs, said) != 1 || strings.Count(logs, "heads-up") != 1 {
		t.Fatalf("status log:\n%s", logs)
	}
	if left := leftInSocketDir(t); len(left) != 0 {
		t.Fatalf("left: %q", left)
	}
}

// Signals held while the heads-up ends don't end the process.
func TestHeldSignalsDontEndTheProcess(t *testing.T) {
	release := holdSignals()
	defer release()
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // a SIGHUP not held would have ended the test binary by now
}

// The hooks name the streamed session, so a hook of another conversation
// in the same claude (after /clear or /resume) gets nothing.
func TestHooksNameTheStreamedSession(t *testing.T) {
	dir := checkout(t)
	_, api := newIngest(t)
	r := writingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"`+"\n")
	var term syncBuffer
	if err := Run(t.Context(), append(r.args, "--", "-p", "x"), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("%v\n%s", err, term.String())
	}
	args := r.agentArgs(t)
	if len(args) < 2 || args[0] != claude.SettingsOption {
		t.Fatalf("claude got %q", args)
	}
	id := args[slices.Index(args, sessionIDOption)+1]
	for _, event := range []string{claude.UserPromptSubmit, claude.PostToolUse} {
		if got := hookCommands(t, args[1], event); len(got) != 1 || !strings.Contains(got[0], " "+sessionFlag+" '"+id+"' ") {
			t.Fatalf("%s hooks %q, want session %s", event, got, id)
		}
	}
}

// setPeerChecked makes the socket's peer checkable or not for the test.
// Tests using it don't run in parallel.
func setPeerChecked(t *testing.T, ok bool) {
	t.Helper()
	before := peerChecked
	peerChecked = ok
	t.Cleanup(func() { peerChecked = before })
}

// Where the socket's caller can't be verified, the heads-up fails closed:
// no socket, no hook for claude (said once), and a hook's subcommand
// connects to nothing; people are still told.
func TestNoPeerCredentialsFailClosed(t *testing.T) {
	setHeadsUpEvery(t, 50*time.Millisecond)
	sock, h := servedHeadsUp(t, overlap("o1", "o1", "bob", "a.go", time.Minute, false))
	setPeerChecked(t, false)
	if out := hookOutput(t, socketFlag, sock.path, eventFlag, claude.UserPromptSubmit); out != "" {
		t.Fatalf("the hook printed %q", out)
	}
	if text, _ := h.pending(); text == "" {
		t.Fatal("the note was taken")
	}
	if _, err := listenHook(filepath.Join(shortTempDir(t), "entire-stream"), "/repo", "s2"); err == nil {
		t.Fatal("a socket was opened")
	}

	dir := checkout(t)
	in, api := newIngest(t)
	in.setOverlaps(`{"overlaps":[{"path":"notes.txt","sessionId":"other","familyRoot":"other","owner":{"id":"u2","login":"bob"},"own":false}]}`)
	r := writingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"; sleep 0.5`+"\n")
	var term syncBuffer
	if err := Run(t.Context(), append(r.args, "--", "-p", "x"), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("%v\n%s", err, term.String())
	}
	if args := r.agentArgs(t); slices.Contains(args, claude.SettingsOption) {
		t.Fatalf("claude got %q", args)
	}
	logs := statusLogs(t, dir)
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
	dir := checkout(t)
	_, api := newIngest(t)
	r := writingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"`+"\n")
	var term syncBuffer
	if err := Run(t.Context(), append(r.args, "--", claude.SettingsOption, `{"disableAllHooks":true}`), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("%v\n%s", err, term.String())
	}
	logs := statusLogs(t, dir)
	if !strings.Contains(logs, "heads-up: the --settings given disable all hooks; the agent won't be told of overlaps (people still are)") ||
		strings.Contains(logs, "told of overlaps by a hook") {
		t.Fatalf("status log:\n%s", logs)
	}
}
