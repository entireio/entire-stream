package codex

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/sessionsource"
)

// heldIngest is an httptest model of entire-api's events ingest that holds
// the first POST whose body holds hold until release is closed.
type heldIngest struct {
	srv     *httptest.Server
	mu      sync.Mutex
	bodies  map[string][]string // by session: each event's kind and body
	hold    string
	held    chan struct{}
	release chan struct{}
	once    sync.Once
	freed   sync.Once
}

func newHeldIngest(t *testing.T, hold string) *heldIngest {
	t.Helper()
	in := &heldIngest{bodies: map[string][]string{}, hold: hold, held: make(chan struct{}), release: make(chan struct{})}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v0/repos/{repo}/stream/sessions/{session}/streams/{stream}/events", func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body) //nolint:errcheck // a short body fails to parse
		var req struct {
			Events []struct {
				Seq  int64           `json:"seq"`
				Kind string          `json:"kind"`
				Body json.RawMessage `json:"body"`
			} `json:"events"`
		}
		if json.Unmarshal(data, &req) != nil || len(req.Events) == 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if strings.Contains(string(data), in.hold) {
			in.once.Do(func() { close(in.held) })
			<-in.release
		}
		in.mu.Lock()
		for _, e := range req.Events {
			s := r.PathValue("session")
			in.bodies[s] = append(in.bodies[s], e.Kind+" "+string(e.Body))
		}
		in.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]int64{"ack": req.Events[len(req.Events)-1].Seq}) //nolint:errcheck // the client sees a short answer
	})
	in.srv = httptest.NewServer(mux)
	t.Cleanup(in.srv.Close)
	t.Cleanup(in.free)
	return in
}

func (in *heldIngest) free() { in.freed.Do(func() { close(in.release) }) }

// has reports whether an event of session holds s.
func (in *heldIngest) has(session, s string) bool {
	in.mu.Lock()
	defer in.mu.Unlock()
	for _, b := range in.bodies[session] {
		if strings.Contains(b, s) {
			return true
		}
	}
	return false
}

func userLine(text string) string {
	return `{"timestamp":"2026-12-10T23:10:14.100Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"` + text + `"}]}}` + "\n"
}

// A started subagent's rollout rewritten as another session's while its
// stream sends (the stream reads its file on its own, and starts a new
// stream over a file rewritten): the new content is never sent as the
// subagent's, its stream stops, left open, and the follow says so once.
func TestFollowSubagentRewrittenWhileSending(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	c, foreign, other := fresh(1), fresh(2), fresh(3)
	s, _ := spawningRoot(t, cfg, c)
	path := writeChild(t, cfg, c, childRollout(t, c, rolloutID))
	in := newHeldIngest(t, "APPENDMARK")
	client := livestream.NewClient(livestream.Config{Credentials: testCredentials{in.srv.URL}})
	t.Cleanup(client.Close)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	rep := &reports{}
	cfg.Report = rep.report
	go func() { done <- follow(ctx, cfg, s, sessionsource.NewStarter(client, sessionsource.Options{}), nil) }()
	t.Cleanup(func() { cancel(); <-done }) //nolint:errcheck // the follow's end isn't checked
	id := rolloutID + ":agent:" + c
	waitFor(t, "the subagent's stream", func() bool { return in.has(id, "session.open") })
	time.Sleep(time.Second) // its file read to its end
	appendFile(t, path, userLine("APPENDMARK"))
	select {
	case <-in.held:
	case <-time.After(10 * time.Second):
		t.Fatal("the append's events never sent")
	}
	if err := os.WriteFile(path, []byte(childRollout(t, other, foreign)+userLine("FOREIGNMARK")), 0o600); err != nil {
		t.Fatal(err)
	}
	in.free()
	waitFor(t, "the subagent refused", func() bool { return rep.count(refusalOf(c)+": its saved file was rewritten") == 1 })
	time.Sleep(2500 * time.Millisecond) // a new stream's wait for its file over
	if in.has(id, "FOREIGNMARK") || in.has(id, "session.close") {
		t.Fatalf("the rewritten content sent, or the stream closed; reports %q", rep.all())
	}
	if n := rep.count(refusalOf(c)); n != 1 {
		t.Fatalf("said %d times: %q", n, rep.all())
	}
}
