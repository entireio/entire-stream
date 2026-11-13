package agentrun

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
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
	return c.url, "01M5CMNQ3J4T730J7VG190KSD0", nil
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
		streamtest.WaitFor(t, "the questions", func() bool { return api.questions() >= target })
	}

	setHeadsUpEvery(t, 30*time.Millisecond)
	api.set(answer(item("other", "other", "a.go"), item("other:agent:x", "other", "a.go"), item("third:agent:y", "third", "b.go")))
	stop := start()
	streamtest.WaitFor(t, "the heads-ups", func() bool { return len(told()) == 2 })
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
	streamtest.WaitFor(t, "the new heads-up", func() bool { return len(told()) == 3 })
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
