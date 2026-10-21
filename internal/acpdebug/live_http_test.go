package acpdebug

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// liveHarness serves the ACP endpoint at / and the debug routes at /debug/.
type liveHarness struct {
	*harness
	debugURL string
}

func newLiveHarness(t *testing.T) *liveHarness {
	t.Helper()
	h := newHarness(t)
	mux := http.NewServeMux()
	mux.Handle("/debug/", h.srv.DebugHandler())
	mux.Handle("/", h.srv)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	h.url, h.client = ts.URL, ts.Client()
	return &liveHarness{harness: h, debugURL: ts.URL + "/debug/live"}
}

func (h *liveHarness) openLive(ctx context.Context, session string) (<-chan string, *http.Response) {
	h.t.Helper()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, h.debugURL+"?session="+session, nil)
	resp, err := h.client.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "text/event-stream" {
		h.t.Fatalf("live status=%d content-type=%q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	ch := make(chan string, 512)
	go func() {
		defer close(ch)
		defer resp.Body.Close()
		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(nil, 1<<20)
		event := ""
		for sc.Scan() {
			line := sc.Text()
			if ev, ok := strings.CutPrefix(line, "event: "); ok {
				event = ev
				continue
			}
			if d, ok := strings.CutPrefix(line, "data: "); ok && event == "" {
				ch <- d
			}
			if line == "" {
				event = ""
			}
		}
	}()
	return ch, resp
}

func (h *liveHarness) liveStatus(query string) int {
	h.t.Helper()
	resp, err := h.client.Get(h.debugURL + query)
	if err != nil {
		h.t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

func (h *liveHarness) connCount() int {
	h.srv.reg.mu.Lock()
	defer h.srv.reg.mu.Unlock()
	return len(h.srv.reg.conns)
}

func TestLiveRejectsMissingAndUnknownSession(t *testing.T) {
	h := newLiveHarness(t)
	if got := h.liveStatus(""); got != http.StatusBadRequest {
		t.Fatalf("no session: %d", got)
	}
	if got := h.liveStatus("?session=nope"); got != http.StatusNotFound {
		t.Fatalf("unknown session: %d", got)
	}
}

func TestLiveReplaysThenStreams(t *testing.T) {
	h := newLiveHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1"}
	h.postJSON(agent, chunk("s1", "a1"))
	h.postJSON(agent, chunk("s1", "a2"))
	live, _ := h.openLive(ctx, "s1")
	for _, want := range []string{"a1", "a2"} {
		if got := textOf(next(t, live)); got != want {
			t.Fatalf("replay got %q want %q", got, want)
		}
	}
	h.postJSON(agent, chunk("s1", "b1"))
	h.postJSON(agent, chunk("s1", "b2"))
	for _, want := range []string{"b1", "b2"} {
		if got := textOf(next(t, live)); got != want {
			t.Fatalf("live got %q want %q", got, want)
		}
	}
	expectSilent(t, live)
	mustContain(t, h.out.String(), "browser viewer", "open live view of s1")
}

// A live preview reaches current viewers but is not replayed: the final
// message replaces it.
func TestLiveReplayLeavesOutPreviews(t *testing.T) {
	h := newLiveHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1"}
	preview := `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"PREVIEW"},"_meta":{"entire":{"preview":{"key":"k","kind":"message"}}}}}}`
	h.postJSON(agent, preview).Body.Close()
	h.postJSON(agent, chunk("s1", "FINAL")).Body.Close()
	live, resp := h.openLive(ctx, "s1")
	defer resp.Body.Close()
	if got := textOf(next(t, live)); got != "FINAL" {
		t.Fatalf("replay got %q want FINAL", got)
	}
	expectSilent(t, live)
	h.postJSON(agent, preview).Body.Close()
	if got := textOf(next(t, live)); got != "PREVIEW" {
		t.Fatalf("live got %q want PREVIEW", got)
	}
}

func TestLiveRacingUpdatesDeliveredExactlyOnce(t *testing.T) {
	for round := 0; round < 5; round++ {
		t.Run(fmt.Sprintf("round%d", round), func(t *testing.T) {
			h := newLiveHarness(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1"}
			h.postJSON(agent, chunk("s1", "u0"))
			const n = 40
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 1; i < n; i++ {
					h.postJSON(agent, chunk("s1", fmt.Sprintf("u%d", i)))
				}
			}()
			live, _ := h.openLive(ctx, "s1")
			wg.Wait()
			seen := map[string]int{}
			for len(seen) < n {
				seen[textOf(next(t, live))]++
			}
			expectSilent(t, live)
			for k, v := range seen {
				if v != 1 {
					t.Fatalf("%s delivered %d times", k, v)
				}
			}
		})
	}
}

func TestLiveReplaysHistoryLongerThanQueue(t *testing.T) {
	h := newLiveHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1"}
	const n = 300
	for i := 0; i < n; i++ {
		h.postJSON(agent, chunk("s1", fmt.Sprintf("u%d", i)))
	}
	live, _ := h.openLive(ctx, "s1")
	for i := 0; i < n; i++ {
		if got, want := textOf(next(t, live)), fmt.Sprintf("u%d", i); got != want {
			t.Fatalf("message %d: got %q want %q", i, got, want)
		}
	}
	expectSilent(t, live)
}

func TestLiveSeesSubagentUpdates(t *testing.T) {
	h := newLiveHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "p1"}
	h.postJSON(agent, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"p1","update":{"sessionUpdate":"subagent_spawned","subagentSessionId":"k1","name":"helper","task":"t"}}}`)
	live, _ := h.openLive(ctx, "p1")
	next(t, live) // replayed spawn
	h.postJSON(agent, chunk("k1", "from-child"))
	m := next(t, live)
	if textOf(m) != "from-child" || m["params"].(map[string]any)["sessionId"] != "k1" {
		t.Fatalf("got %v", m)
	}
}

func TestLiveDisconnectRemovesOnlyTheViewer(t *testing.T) {
	h := newLiveHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	agentConn := h.initialize()
	agent := map[string]string{headerConnectionID: agentConn, headerSessionID: "s1"}
	h.postJSON(agent, chunk("s1", "x"))
	live, _ := h.openLive(ctx, "s1")
	next(t, live)
	if n := h.connCount(); n != 2 {
		t.Fatalf("connections with viewer = %d, want 2", n)
	}
	var viewerID string
	h.srv.trk.mu.Lock()
	for conn := range h.srv.trk.sessions["s1"].Viewers {
		viewerID = conn
	}
	h.srv.trk.mu.Unlock()
	if viewerID == "" {
		t.Fatal("no viewer registered")
	}
	h.postJSON(agent, chunk("s1", "y"))
	if got := textOf(next(t, live)); got != "y" {
		t.Fatalf("got %q", got)
	}

	cancel()
	expectClosed(t, live)
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, ok := h.srv.reg.lookup(viewerID); !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("viewer connection not removed")
		}
		time.Sleep(5 * time.Millisecond)
	}
	waitLog(t, h.harness, "live view of s1 ended")

	h.srv.trk.mu.Lock()
	s := h.srv.trk.sessions["s1"]
	status, viewers, before := s.Status, len(s.Viewers), s.Forwarded
	h.srv.trk.mu.Unlock()
	if status == statusEnded || status == statusClosed {
		t.Fatalf("session status = %q after viewer left", status)
	}
	if viewers != 0 {
		t.Fatalf("viewers = %d, want 0", viewers)
	}
	h.postJSON(agent, chunk("s1", "z"))
	h.srv.trk.mu.Lock()
	after := h.srv.trk.sessions["s1"].Forwarded
	h.srv.trk.mu.Unlock()
	if after != before {
		t.Fatalf("forwarded %d -> %d after viewer left", before, after)
	}
}

func TestLiveEndsOnCloseAndRefusedAfter(t *testing.T) {
	h := newLiveHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1"}
	h.postJSON(agent, chunk("s1", "x"))
	live, _ := h.openLive(ctx, "s1")
	next(t, live)
	h.srv.Close()
	expectClosed(t, live)
	if got := h.liveStatus("?session=s1"); got != http.StatusServiceUnavailable {
		t.Fatalf("after Close: %d", got)
	}
}

func TestLiveKeepalivePing(t *testing.T) {
	h := newLiveHarness(t)
	h.srv.keepalive = 20 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1"}
	h.postJSON(agent, chunk("s1", "x"))
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, h.debugURL+"?session=s1", nil)
	resp, err := h.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	found := make(chan bool, 1)
	go func() {
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			if sc.Text() == ": ping" {
				found <- true
				return
			}
		}
		found <- false
	}()
	select {
	case ok := <-found:
		if !ok {
			t.Fatal("stream ended without a ping")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no : ping comment on an idle live stream")
	}
}

func TestLiveOpenCloseDoesNotGrowDeletedSet(t *testing.T) {
	h := newLiveHarness(t)
	agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1"}
	h.postJSON(agent, chunk("s1", "x"))
	h.srv.trk.mu.Lock()
	before := len(h.srv.trk.deleted)
	h.srv.trk.mu.Unlock()
	for i := 0; i < 5; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		live, _ := h.openLive(ctx, "s1")
		next(t, live)
		cancel()
		expectClosed(t, live)
	}
	deadline := time.Now().Add(2 * time.Second)
	for h.connCount() != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("viewers not removed: %d conns", h.connCount())
		}
		time.Sleep(5 * time.Millisecond)
	}
	waitLog(t, h.harness, "browser viewer stopped watching s1")
	h.srv.trk.mu.Lock()
	after := len(h.srv.trk.deleted)
	h.srv.trk.mu.Unlock()
	if after != before {
		t.Fatalf("deleted set grew %d -> %d", before, after)
	}
}

// A Close that lands after the done check but before the connection is
// created yields a born-closed connection; that must be a 503, not a 200
// that ends at once.
func TestLiveCloseRacingOpenIs503(t *testing.T) {
	h := newLiveHarness(t)
	agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1"}
	h.postJSON(agent, chunk("s1", "x"))
	h.srv.reg.mu.Lock()
	h.srv.reg.closed = true // as closeAll leaves it, with s.done still open
	h.srv.reg.mu.Unlock()
	if got := h.liveStatus("?session=s1"); got != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503", got)
	}
}

const spawnP1K1 = `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"p1","update":{"sessionUpdate":"subagent_spawned","subagentSessionId":"k1","name":"helper","task":"t"}}}`

func TestLiveReplaysSubagentHistoryInOrderThenLiveOnce(t *testing.T) {
	h := newLiveHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "p1"}
	h.postJSON(agent, spawnP1K1)
	h.postJSON(agent, chunk("p1", "p-a"))
	h.postJSON(agent, chunk("k1", "k-a"))
	h.postJSON(agent, chunk("p1", "p-b"))
	h.postJSON(agent, chunk("k1", "k-b"))
	live, _ := h.openLive(ctx, "p1")
	for _, want := range []string{"subagent_spawned", "p-a", "k-a", "p-b", "k-b"} {
		if got := textOf(next(t, live)); got != want {
			t.Fatalf("replay got %q want %q", got, want)
		}
	}
	h.postJSON(agent, chunk("k1", "k-c"))
	if got := textOf(next(t, live)); got != "k-c" {
		t.Fatalf("live got %q", got)
	}
	expectSilent(t, live)
}

func TestLiveRacingParentAndChildUpdatesExactlyOnce(t *testing.T) {
	for round := 0; round < 5; round++ {
		t.Run(fmt.Sprintf("round%d", round), func(t *testing.T) {
			h := newLiveHarness(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "p1"}
			h.postJSON(agent, spawnP1K1)
			const n = 40
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < n; i++ {
					sess := "p1"
					if i%2 == 1 {
						sess = "k1"
					}
					h.postJSON(agent, chunk(sess, fmt.Sprintf("u%d", i)))
				}
			}()
			live, _ := h.openLive(ctx, "p1")
			wg.Wait()
			seen := map[string]int{}
			for len(seen) < n+1 { // + the spawn update
				seen[textOf(next(t, live))]++
			}
			expectSilent(t, live)
			for k, v := range seen {
				if v != 1 {
					t.Fatalf("%s delivered %d times", k, v)
				}
			}
		})
	}
}

// The live stream starts with a named "hello" event carrying the viewer's
// connection id, so the page can POST prompts on that connection.
func TestLiveSendsHelloWithConnection(t *testing.T) {
	h := newLiveHarness(t)
	conn := h.initialize()
	h.postJSON(map[string]string{headerConnectionID: conn, headerSessionID: "s1"}, chunk("s1", "a"))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, h.debugURL+"?session=s1", nil)
	resp, err := h.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	sc := bufio.NewScanner(resp.Body)
	var lines []string
	for len(lines) < 2 && sc.Scan() {
		lines = append(lines, sc.Text())
	}
	if len(lines) < 2 || lines[0] != "event: hello" || !strings.HasPrefix(lines[1], `data: {"conn":"conn_`) {
		t.Fatalf("first lines = %q", lines)
	}
}
