package agentrun

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/entireio/cli/transcript"
	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/sessionsource"
)

type deliverCreds struct{ url string }

func (c deliverCreds) Token(context.Context) (string, error)          { return "t", nil }
func (c deliverCreds) Target(context.Context) (string, string, error) { return c.url, "r1", nil }
func (deliverCreds) RefreshToken(context.Context) error               { return nil }
func (deliverCreds) RefreshTarget(context.Context) error              { return nil }

type deliverAdapter struct{}

func (deliverAdapter) Feed([]byte) []transcript.Record { return []transcript.Record{{}} }

// deliverIngest acks every event in order, except that requests for a
// session in held wait until release.
type deliverIngest struct {
	mu      sync.Mutex
	held    map[string]chan struct{}
	stored  map[string]int
	pending atomic.Int32
	refuse  atomic.Int32 // an HTTP status to answer every request with; 0: none
}

func newDeliverIngest(t *testing.T) (*deliverIngest, string) {
	in := &deliverIngest{held: map[string]chan struct{}{}, stored: map[string]int{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Events []struct {
				Seq int `json:"seq"`
			} `json:"events"`
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || json.Unmarshal(body, &req) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		in.mu.Lock()
		var held chan struct{}
		for id, ch := range in.held {
			if strings.Contains(r.URL.Path, "/sessions/"+id+"/") {
				held = ch
			}
		}
		in.mu.Unlock()
		if held != nil {
			in.pending.Add(1)
			select {
			case <-held:
			case <-r.Context().Done():
			}
			in.pending.Add(-1)
			if r.Context().Err() != nil {
				return
			}
		}
		if status := in.refuse.Load(); status != 0 {
			w.WriteHeader(int(status))
			return
		}
		in.mu.Lock()
		defer in.mu.Unlock()
		key := r.URL.Path
		for _, e := range req.Events {
			if e.Seq == in.stored[key]+1 {
				in.stored[key]++
			}
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]int{"ack": in.stored[key]}); err != nil {
			t.Errorf("encode the ack: %v", err)
		}
	}))
	t.Cleanup(srv.Close)
	return in, srv.URL
}

func (in *deliverIngest) hold(id string) (release func()) {
	in.mu.Lock()
	defer in.mu.Unlock()
	ch := make(chan struct{})
	in.held[id] = ch
	return sync.OnceFunc(func() { close(ch) })
}

// deliverStarter is a LinkStarter reporting root's delivery, with how many
// times it was reported.
func deliverStarter(t *testing.T, url, root string) (*LinkStarter, *atomic.Int32) {
	t.Helper()
	client := livestream.NewClient(livestream.Config{
		Credentials: deliverCreds{url}, StateDir: filepath.Join(t.TempDir(), "state"),
		FlushDelay: 5 * time.Millisecond, MinBackoff: 5 * time.Millisecond, MaxBackoff: 20 * time.Millisecond,
	})
	t.Cleanup(client.Close)
	var n atomic.Int32
	s := &LinkStarter{
		Starter:   sessionsource.NewStarter(client, sessionsource.Options{}),
		link:      func(string) {},
		deliverID: root,
		delivered: func() { n.Add(1) },
	}
	return s, &n
}

func deliverTranscript(t *testing.T, id string) sessionsource.Transcript {
	t.Helper()
	path := filepath.Join(t.TempDir(), strings.ReplaceAll(id, ":", "_")+".jsonl")
	if err := os.WriteFile(path, []byte("{\"a\":1}\n{\"a\":2}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return sessionsource.Transcript{
		SessionID: id, Agent: "X", CWD: "/",
		NewAdapter: func() sessionsource.Adapter { return deliverAdapter{} },
		Open:       func() (*os.File, error) { return os.Open(path) },
	}
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Another session's ack (a subagent's) is not the attached session's: only
// the root's own ack reports it, once.
func TestDeliveredOnlyForTheAttachedSession(t *testing.T) {
	in, url := newDeliverIngest(t)
	release := in.hold("root")
	t.Cleanup(release)
	s, delivered := deliverStarter(t, url, "root")

	root, err := s.Start(t.Context(), deliverTranscript(t, "root"))
	if err != nil {
		t.Fatal(err)
	}
	child, err := s.Start(t.Context(), deliverTranscript(t, "root:agent:sub"))
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the root's request held", func() bool { return in.pending.Load() > 0 })
	time.Sleep(100 * time.Millisecond) // time for a wrong report from the subagent's ack
	if got := delivered.Load(); got != 0 {
		t.Fatalf("delivered %d times on the subagent's ack, want 0", got)
	}

	release()
	if err := root.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the root reported", func() bool { return delivered.Load() == 1 })
	time.Sleep(50 * time.Millisecond)
	if got := delivered.Load(); got != 1 {
		t.Fatalf("delivered %d times, want once", got)
	}
}

// A stream stopped before its first ack and started again (OpenCode's
// retry after its log failed to open, Codex's switch to a continuation
// rollout) still reports once its content is acked.
func TestDeliveredAfterARestartBeforeTheFirstAck(t *testing.T) {
	in, url := newDeliverIngest(t)
	release := in.hold("s1")
	t.Cleanup(release)
	s, delivered := deliverStarter(t, url, "s1")
	tr := deliverTranscript(t, "s1")

	first, err := s.Start(t.Context(), tr)
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the first request held", func() bool { return in.pending.Load() > 0 })
	first.Stop()
	release()

	second, err := s.Start(t.Context(), tr)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Stop()
	waitUntil(t, "the restarted stream reported", func() bool { return delivered.Load() == 1 })
}

// failedStarter is deliverStarter noting what failed is called with.
func failedStarter(t *testing.T, url, root string) (*LinkStarter, *atomic.Int32, func() []error) {
	t.Helper()
	s, delivered := deliverStarter(t, url, root)
	var mu sync.Mutex
	var errs []error
	s.failed = func(err error) {
		mu.Lock()
		errs = append(errs, err)
		mu.Unlock()
	}
	return s, delivered, func() []error {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(errs)
	}
}

// A server refusing the attached session for good (403): failed, with why,
// once; never delivered.
func TestFailedWhenTheServerRefusesTheSession(t *testing.T) {
	in, url := newDeliverIngest(t)
	in.refuse.Store(http.StatusForbidden)
	s, delivered, failures := failedStarter(t, url, "s1")
	if _, err := s.Start(t.Context(), deliverTranscript(t, "s1")); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "failed", func() bool { return len(failures()) > 0 })
	time.Sleep(50 * time.Millisecond)
	if got := failures(); len(got) != 1 || !strings.Contains(got[0].Error(), "403") {
		t.Fatalf("failed with %v, want once, saying 403", got)
	}
	if delivered.Load() != 0 {
		t.Fatal("delivered a refused session")
	}
}

// A stream the agent stops (a restart) before its first ack is no failure:
// the next Start tries again.
func TestNotFailedWhenTheAgentStopsItsStream(t *testing.T) {
	in, url := newDeliverIngest(t)
	release := in.hold("s1")
	t.Cleanup(release)
	s, _, failures := failedStarter(t, url, "s1")
	sess, err := s.Start(t.Context(), deliverTranscript(t, "s1"))
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "a request held", func() bool { return in.pending.Load() > 0 })
	sess.Stop()
	time.Sleep(100 * time.Millisecond)
	if got := failures(); len(got) != 0 {
		t.Fatalf("failed with %v on the agent's own stop", got)
	}
}
