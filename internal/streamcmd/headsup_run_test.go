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
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// setHeadsUpEvery makes the heads-up ask every d for the test. Tests using
// it don't run in parallel.
func setHeadsUpEvery(t *testing.T, d time.Duration) {
	t.Helper()
	before := headsUpEvery
	headsUpEvery = d
	t.Cleanup(func() { headsUpEvery = before })
}

// recordNotifications records the desktop notifications shown during the
// test (their last argument, the body), instead of showing them. Tests
// using it don't run in parallel.
func recordNotifications(t *testing.T) func() []string {
	t.Helper()
	var mu sync.Mutex
	var bodies []string
	before := notifyRun
	notifyRun = func(_ context.Context, _ string, args ...string) error {
		mu.Lock()
		defer mu.Unlock()
		bodies = append(bodies, args[len(args)-1])
		return nil
	}
	t.Cleanup(func() { notifyRun = before })
	return func() []string { mu.Lock(); defer mu.Unlock(); return slices.Clone(bodies) }
}

// The person of `entire stream claude` hears of a new overlap once, in the
// status log and on the desktop; claude's arguments are its own (it is
// only observed). Only the root session is asked about.
func TestClaudePersonGetsTheHeadsUp(t *testing.T) {
	setHeadsUpEvery(t, 50*time.Millisecond)
	shown := recordNotifications(t)
	dir := checkout(t)
	in, api := newIngest(t)
	at := time.Now().Add(-3 * time.Minute).UTC().Format(time.RFC3339)
	in.setOverlaps(`{"overlaps":[{"path":"notes.txt","sessionId":"other","familyRoot":"other","owner":{"id":"u2","login":"bob"},"lastEditAt":"` + at + `","own":false}]}`)
	r := writingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"; sleep 0.5`+"\n")
	var term syncBuffer
	if err := Run(t.Context(), append(r.args, "--", "-p", "x"), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("%v\n%s", err, term.String())
	}
	const told = `"bob"'s live session also edited "notes.txt" 3 min ago and is still running.`
	logs := statusLogs(t, dir)
	if line := "heads-up: " + told + " (session other)"; strings.Count(logs, line) != 1 {
		t.Errorf("the status log has %q %d times:\n%s", line, strings.Count(logs, line), logs)
	}
	if runtime.GOOS == "darwin" || runtime.GOOS == linux {
		if got := shown(); !slices.Equal(got, []string{told}) {
			t.Errorf("desktop notifications %q, want %q once", got, told)
		}
	}
	args := r.agentArgs(t)
	if !slices.Equal(args[2:], []string{"-p", "x"}) {
		t.Errorf("claude got %q, want --session-id then its own arguments", args)
	}
	id := args[slices.Index(args, sessionIDOption)+1]
	if asked := in.askedFor(); len(asked) == 0 || slices.ContainsFunc(asked, func(s string) bool { return s != id }) {
		t.Errorf("overlaps asked for %q, want only the root session %s", asked, id)
	}
}

// --no-heads-up: no questions about overlaps.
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
	if asked := in.askedFor(); len(asked) != 0 {
		t.Fatalf("overlaps asked for %q", asked)
	}
	if logs := statusLogs(t, dir); strings.Contains(logs, "heads-up") {
		t.Fatalf("status log:\n%s", logs)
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
// model) through the stream client and the poller to the status log and
// the desktop: a session and its subagent editing one file are one
// heads-up, another family's subagent is its own; each is told once, and a
// restart tells nothing again.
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
	var lines, shown []string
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
	notified := func() []string { mu.Lock(); defer mu.Unlock(); return slices.Clone(shown) }
	// The desktop, its notifications recorded, a minute apart: each poll's
	// lines are shown at once.
	now := time.Now()
	desktop := &desktop{goos: linux, report: report,
		now: func() time.Time { mu.Lock(); defer mu.Unlock(); now = now.Add(notifyEvery); return now },
		run: func(_ context.Context, _ string, args ...string) error {
			mu.Lock()
			defer mu.Unlock()
			shown = append(shown, args[len(args)-1])
			return nil
		}}
	start := func() func() {
		client := livestream.NewClient(livestream.Config{Credentials: staticCreds{srv.URL}, StateDir: state, Report: report})
		if err := client.Claim(root); err != nil {
			t.Fatal(err)
		}
		h := newHeadsUp(client, root, report, desktop)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); h.run(ctx, nil) }()
		return func() { cancel(); <-done; client.Close() }
	}
	// waitPolls waits for n more questions.
	waitPolls := func(n int) {
		t.Helper()
		target := api.questions() + n
		waitFor(t, "the questions", func() bool { return api.questions() >= target })
	}

	setHeadsUpEvery(t, 30*time.Millisecond)
	api.set(answer(item("other", "other", "a.go"), item("other:agent:x", "other", "a.go"), item("third:agent:y", "third", "b.go")))
	stop := start()
	waitFor(t, "the heads-ups", func() bool { return len(told()) == 2 })
	waitPolls(2)
	if got := told(); len(got) != 2 || !strings.Contains(got[0], `"a.go"`) || !strings.Contains(got[0], "(session other)") ||
		!strings.Contains(got[1], `"b.go"`) || !strings.Contains(got[1], "(session third:agent:y)") {
		t.Fatalf("told %q", got)
	}
	if got := notified(); len(got) != 1 || !strings.Contains(got[0], `"a.go"`) || !strings.HasSuffix(got[0], " (and 1 more)") {
		t.Fatalf("desktop notifications %q, want one of both", got)
	}

	// A new family's overlap is told once more.
	api.set(answer(item("other", "other", "a.go"), item("fourth", "fourth", "c.go")))
	waitFor(t, "the new heads-up", func() bool { return len(told()) == 3 })
	waitPolls(2)
	if got := notified(); len(got) != 2 || !strings.Contains(got[1], `"c.go"`) {
		t.Fatalf("desktop notifications %q, want the new one", got)
	}
	stop()

	// A restart, with the same answer: nothing is told again.
	before, beforeShown := len(told()), len(notified())
	stop = start()
	defer stop()
	waitPolls(3)
	if got := len(told()); got != before {
		t.Fatalf("a restart told again: %q", told()[before:])
	}
	if got := notified(); len(got) != beforeShown {
		t.Fatalf("a restart showed again: %q", got[beforeShown:])
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	for i, s := range api.asked {
		if s != root || api.auth[i] != "Bearer tok-1" {
			t.Fatalf("asked about %q with %q", s, api.auth[i])
		}
	}
}

// A claude subcommand (claude mcp …) runs no session: its stream never
// starts, so nothing is asked or said.
func TestClaudeSubcommandAsksNothing(t *testing.T) {
	setHeadsUpEvery(t, 50*time.Millisecond)
	dir := checkout(t)
	in, api := newIngest(t)
	in.setOverlaps(`{"overlaps":[]}`)
	r := writingClaude(t, dir, api, "sleep 0.3\n")
	var term syncBuffer
	_ = Run(t.Context(), append(r.args, "--", "mcp", listCmd), strings.NewReader(""), &term, &term) //nolint:errcheck // no session streams: only the heads-up is checked
	if asked := in.askedFor(); len(asked) != 0 {
		t.Fatalf("overlaps asked for %q", asked)
	}
	if logs := statusLogs(t, dir); strings.Contains(logs, "heads-up") {
		t.Fatalf("status log:\n%s", logs)
	}
}
