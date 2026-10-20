package streamobserver

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/acpdebug"
)

// With a forwarding debug server (TEMPORARY, acpdebug/forward.go), the
// observer prints the repo's live list at startup, then each session's live
// link once its stream opens, or why it isn't available. A Claude session's
// stream opens with the model of its first assistant record.
func TestForwardStatusReported(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		status int
		want   string
	}{
		{"live", http.StatusOK, "Live (entire.io): http://web.test/f/p/r/live/fwd1"},
		{"refused", http.StatusUnauthorized, "Live view unavailable: entire-api refused the token (HTTP 401"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			opened := make(chan string, 1)
			ingest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					Events []struct {
						Seq  int64  `json:"seq"`
						Kind string `json:"kind"`
						Body struct {
							Model string `json:"model"`
						} `json:"body"`
					} `json:"events"`
				}
				_ = json.NewDecoder(r.Body).Decode(&req) //nolint:errcheck // an empty batch acks 0
				var ack int64
				if n := len(req.Events); n > 0 {
					ack = req.Events[n-1].Seq
					if req.Events[0].Kind == "session.open" {
						select {
						case opened <- req.Events[0].Body.Model:
						default:
						}
					}
				}
				w.WriteHeader(tc.status)
				_, _ = fmt.Fprintf(w, `{"ack":%d}`, ack)
			}))
			t.Cleanup(ingest.Close)
			srv := acpdebug.New(acpdebug.Options{Out: io.Discard, Forward: &acpdebug.ForwardOptions{
				API: ingest.URL, RepoID: "01M5DDRXRD0995NRRTHMWHBBBA", Token: "tok", ViewerBase: "http://web.test/f/p/r/live/",
			}})
			t.Cleanup(srv.Close)
			mux := http.NewServeMux()
			mux.Handle("/acp", srv)
			hs := httptest.NewServer(mux)
			t.Cleanup(hs.Close)

			store := newTestStore(t)
			ready := make(chan string, 1)
			reports := make(chan string, 64)
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() {
				done <- Run(ctx, Config{Repo: store.repo, ClaudeHome: store.home, Server: hs.URL + "/acp",
					Ready: func(s string) { ready <- s }, Report: func(s string) { reports <- s }})
			}()
			t.Cleanup(func() { cancel(); <-done })
			endpoint := <-ready
			waitReport(t, reports, "Watch live: http://web.test/f/p/r/live")

			path := filepath.Join(store.dir, "fwd1.jsonl")
			writeTest(t, path, "")
			// The SessionStart hook is answered with the link at once.
			link, err := forward(t.Context(), endpoint, Event{Repo: store.repo, SessionID: "fwd1", Transcript: path, Kind: eventSessionStart})
			if err != nil || link != "http://web.test/f/p/r/live/fwd1" {
				t.Fatalf("SessionStart answered %q, %v", link, err)
			}
			// The stream opens on the first content; a later POST carries
			// its status. Keep writing until it is reported.
			text := "{\"type\":\"user\",\"message\":{\"content\":\"hello\"}}\n"
			line := "{\"type\":\"assistant\",\"uuid\":\"a1\",\"message\":{\"model\":\"claude-test-1\",\"content\":\"hi\"}}\n"
			deadline := time.Now().Add(10 * time.Second)
			for {
				text += line
				writeTest(t, path, text)
				if r, ok := findReport(reports, tc.want, 300*time.Millisecond); ok {
					if strings.Contains(r, "\n") {
						t.Fatalf("multi-line report %q", r)
					}
					if model := <-opened; model != "claude-test-1" {
						t.Fatalf("session.open model %q, want claude-test-1", model)
					}
					return
				}
				if time.Now().After(deadline) {
					t.Fatalf("never reported %q", tc.want)
				}
			}
		})
	}
}

func waitReport(t *testing.T, reports <-chan string, prefix string) {
	t.Helper()
	if _, ok := findReport(reports, prefix, 5*time.Second); !ok {
		t.Fatalf("never reported %q", prefix)
	}
}

// findReport waits up to wait for a report starting with prefix.
func findReport(reports <-chan string, prefix string, wait time.Duration) (string, bool) {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	for {
		select {
		case r := <-reports:
			if strings.HasPrefix(r, prefix) {
				return r, true
			}
		case <-timer.C:
			return "", false
		}
	}
}

// The hook command shows the link in Claude as a systemMessage, only at a
// session's start, and prints nothing when there is no link or no observer.
func TestHookPrintsLiveLink(t *testing.T) {
	t.Parallel()
	const repo, startup = "/repo", "startup"
	receiver := func(liveList string) string {
		events := make(chan Event, 8)
		hs := httptest.NewServer(hookHandler(strings.Repeat("a", 64), repo, liveList, events, newPreviewBox(), nil))
		t.Cleanup(hs.Close)
		return hs.URL + "/hook#" + strings.Repeat("a", 64)
	}
	on, off := receiver("http://web.test/f/p/r/live"), receiver("")
	down := httptest.NewServer(http.NotFoundHandler())
	down.Close()
	for _, tc := range []struct {
		name, endpoint, event, source, want string
	}{
		{"start", on, eventSessionStart, startup, `{"systemMessage":"Streaming live: http://web.test/f/p/r/live/s1"}` + "\n"},
		{"resume", on, eventSessionStart, "resume", `{"systemMessage":"Streaming live: http://web.test/f/p/r/live/s1"}` + "\n"},
		{"compact", on, eventSessionStart, "compact", ""},
		{"turn", on, "UserPromptSubmit", "", ""},
		{"not forwarding", off, eventSessionStart, startup, ""},
		{"no observer", down.URL + "/hook#" + strings.Repeat("a", 64), eventSessionStart, startup, ""},
	} {
		in, err := json.Marshal(map[string]string{"session_id": "s1", "transcript_path": "/t", "cwd": repo, "hook_event_name": tc.event, "source": tc.source})
		if err != nil {
			t.Fatal(err)
		}
		var out strings.Builder
		_ = HandleHook(t.Context(), strings.NewReader(string(in)), &out, tc.endpoint) //nolint:errcheck // the hook command ignores it too
		if out.String() != tc.want {
			t.Errorf("%s: printed %q, want %q", tc.name, out.String(), tc.want)
		}
	}
}
