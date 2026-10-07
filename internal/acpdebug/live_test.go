package acpdebug

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func chunk(sess, text string) string {
	return `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"` + sess + `","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"` + text + `"}}}}`
}

// textOf returns an update's text, or its sessionUpdate kind if it has none.
func textOf(m map[string]any) string {
	u, _ := m["params"].(map[string]any)["update"].(map[string]any)
	if c, ok := u["content"].(map[string]any); ok {
		return c["text"].(string)
	}
	return fmt.Sprint(u["sessionUpdate"])
}

// loadAndWatch opens a viewer connection, loads sess and returns the
// replayed texts plus the viewer's session stream for live updates.
func loadAndWatch(t *testing.T, h *harness, ctx context.Context, sess string) (replayed []string, live <-chan string) {
	t.Helper()
	viewer := h.initialize()
	connStream := h.openStream(ctx, viewer, "")
	live = h.openStream(ctx, viewer, sess)
	h.postJSON(map[string]string{headerConnectionID: viewer}, `{"jsonrpc":"2.0","id":1,"method":"session/load","params":{"sessionId":"`+sess+`","cwd":"/r","mcpServers":[]}}`)
	for {
		m := next(t, connStream)
		if m["id"] == float64(1) {
			return replayed, live
		}
		replayed = append(replayed, textOf(m))
	}
}

func TestLiveUpdatesReachViewerAfterLoad(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1"}
	h.postJSON(agent, chunk("s1", "before-1"))
	h.postJSON(agent, chunk("s1", "before-2"))

	replayed, live := loadAndWatch(t, h, ctx, "s1")
	if strings.Join(replayed, ",") != "before-1,before-2" {
		t.Fatalf("replayed %v", replayed)
	}
	h.postJSON(agent, chunk("s1", "after-1"))
	h.postJSON(agent, chunk("s1", "after-2"))
	for _, want := range []string{"after-1", "after-2"} {
		if got := textOf(next(t, live)); got != want {
			t.Fatalf("live got %q want %q", got, want)
		}
	}
	mustContain(t, h.out.String(), "watching s1", "↻ forwarded live to 1 participant(s)")
}

// Updates racing with session/load must reach the viewer exactly once:
// either in the replay or live.
func TestLoadRacingUpdatesDeliversEachExactlyOnce(t *testing.T) {
	for round := 0; round < 20; round++ {
		h := newHarness(t)
		ctx, cancel := context.WithCancel(context.Background())
		agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1"}
		h.postJSON(agent, chunk("s1", "u0")) // session exists before load
		const n = 40
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 1; i < n; i++ {
				h.postJSON(agent, chunk("s1", fmt.Sprintf("u%d", i)))
			}
		}()
		replayed, live := loadAndWatch(t, h, ctx, "s1")
		wg.Wait()
		seen := map[string]int{}
		for _, r := range replayed {
			seen[r]++
		}
		for len(seen) < n {
			select {
			case d := <-live:
				if !strings.Contains(d, "session/update") {
					continue
				}
				var m map[string]any
				_ = jsonUnmarshal(d, &m)
				seen[textOf(m)]++
			case <-time.After(2 * time.Second):
				t.Fatalf("round %d: only %d/%d updates seen: %v", round, len(seen), n, seen)
			}
		}
		for k, v := range seen {
			if v != 1 {
				t.Fatalf("round %d: %s delivered %d times", round, k, v)
			}
		}
		select {
		case d := <-live:
			t.Fatalf("round %d: extra live message %s", round, d)
		case <-time.After(50 * time.Millisecond):
		}
		cancel()
	}
}

func TestViewerSeesSubagentUpdates(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "p1"}
	h.postJSON(agent, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"p1","update":{"sessionUpdate":"subagent_spawned","subagentSessionId":"k1","name":"helper","task":"t"}}}`)
	_, live := loadAndWatch(t, h, ctx, "p1")
	h.postJSON(agent, chunk("k1", "from-child"))
	m := next(t, live)
	if textOf(m) != "from-child" || m["params"].(map[string]any)["sessionId"] != "k1" {
		t.Fatalf("got %v", m)
	}
}

func TestViewerStopsReceivingAfterDelete(t *testing.T) {
	h := newHarness(t)
	agentConn := h.initialize()
	agent := map[string]string{headerConnectionID: agentConn, headerSessionID: "s1"}
	h.postJSON(agent, chunk("s1", "x"))

	viewer := h.initialize()
	h.postJSON(map[string]string{headerConnectionID: viewer}, `{"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"s1","cwd":"/r","mcpServers":[]}}`)
	req, _ := newDelete(h.url, viewer)
	resp, err := h.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	before := strings.Count(h.out.String(), "forwarded live")
	h.postJSON(agent, chunk("s1", "y"))
	if strings.Count(h.out.String(), "forwarded live") != before {
		t.Fatal("forwarded to a deleted viewer")
	}
	mustContain(t, h.out.String(), "stopped watching s1 (connection deleted)")
}

func jsonUnmarshal(s string, v any) error { return json.Unmarshal([]byte(s), v) }

func newDelete(url, conn string) (*http.Request, error) {
	req, err := http.NewRequest(http.MethodDelete, url, nil)
	if err == nil {
		req.Header.Set(headerConnectionID, conn)
	}
	return req, err
}
