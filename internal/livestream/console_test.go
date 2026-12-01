package livestream

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// hostAPI is a minimal host side of entire-api: it records each call's
// path and body and answers from answers (by path; default 200 {}).
type hostAPI struct {
	mu      sync.Mutex
	calls   []string
	bodies  []json.RawMessage
	answers map[string]func(w http.ResponseWriter)
}

func newHostAPI(t *testing.T) (*hostAPI, *Client) {
	t.Helper()
	h := &hostAPI{answers: map[string]func(http.ResponseWriter){}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		h.mu.Lock()
		h.calls = append(h.calls, r.Method+" "+r.URL.Path)
		h.bodies = append(h.bodies, body)
		answer := h.answers[r.URL.Path]
		h.mu.Unlock()
		if answer != nil {
			answer(w)
			return
		}
		writeString(t, w, `{}`)
	}))
	t.Cleanup(srv.Close)
	c := NewClient(Config{Credentials: staticCreds{api: srv.URL, repo: "R1"}})
	t.Cleanup(c.Close)
	return h, c
}

func (h *hostAPI) answer(path string, f func(http.ResponseWriter)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.answers[path] = f
}

func (h *hostAPI) body(i int) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return string(h.bodies[i])
}

const s1Host = "/api/v0/repos/R1/stream/sessions/s1/host/"

func reply(t *testing.T, status int, body string) func(http.ResponseWriter) {
	t.Helper()
	return func(w http.ResponseWriter) {
		if status != http.StatusOK {
			w.Header().Set("Content-Type", "application/problem+json")
		}
		w.WriteHeader(status)
		writeString(t, w, body)
	}
}

func TestAck(t *testing.T) {
	t.Parallel()
	h, c := newHostAPI(t)
	h.answer(s1Host+"ack", reply(t, 200, `{"seq":3,"state":"delivered"}`))
	if err := c.Ack(t.Context(), "s1", 3); err != nil {
		t.Fatal(err)
	}
	if h.body(0) != `{"seq":3}` {
		t.Fatalf("ack body %s", h.body(0))
	}
	h.answer(s1Host+"ack", reply(t, 409, `{"error":"the prompt was not delivered","code":"undelivered"}`))
	if err := c.Ack(t.Context(), "s1", 4); !errors.Is(err, ErrUndelivered) {
		t.Fatalf("Ack of an undelivered prompt = %v, want ErrUndelivered", err)
	}
	h.answer(s1Host+"ack", reply(t, 404, `{"error":"no such prompt","code":"no_prompt"}`))
	if err := c.Ack(t.Context(), "s1", 9); !errors.Is(err, ErrUndelivered) {
		t.Fatalf("Ack of an unknown prompt = %v, want it dropped as ErrUndelivered", err)
	}
	h.answer(s1Host+"ack", reply(t, 500, `{"error":"db down"}`))
	err := c.Ack(t.Context(), "s1", 5)
	if re, ok := errors.AsType[*ReadError](err); !ok || errors.Is(err, ErrUndelivered) || re.Message != "db down" {
		t.Fatalf("Ack on a 500 = %v, want a ReadError with the server's message, not ErrUndelivered", err)
	}
}

func TestPermissionOpenThenResolve(t *testing.T) {
	t.Parallel()
	h, c := newHostAPI(t)
	h.answer(s1Host+"permissions", reply(t, 200, `{"requestId":"toolu_01","state":"pending","webProposal":{"decision":"allow","reason":""}}`))
	st, err := c.OpenPermission(t.Context(), "s1", "toolu_01", PermissionOpen{Tool: "Bash", Summary: "git push", SummaryRedacted: true,
		Subagent: &Subagent{ID: "task_1", Description: "Explore: find the race"}})
	if err != nil || st.State != "pending" || st.WebProposal == nil || st.WebProposal.Decision != "allow" {
		t.Fatalf("open = %+v, %v", st, err)
	}
	h.answer(s1Host+"permissions", reply(t, 200, `{"requestId":"toolu_01","state":"allowed"}`))
	// The first resolve won elsewhere: the answer is the stored state.
	if st, err := c.ResolvePermission(t.Context(), "s1", "toolu_01", PermissionResolve{Decision: "deny", Via: "terminal", Reason: "not now"}); err != nil || st.State != "allowed" {
		t.Fatalf("resolve = %+v, %v; want the stored allowed", st, err)
	}
	if _, err := c.ResolvePermission(t.Context(), "s1", "toolu_02", PermissionResolve{Expired: "turn_end"}); err != nil {
		t.Fatal(err)
	}
	want := []string{
		`{"requestId":"toolu_01","open":{"tool":"Bash","summary":"git push","summaryTruncated":false,"summaryRedacted":true,"subagent":{"id":"task_1","description":"Explore: find the race"}}}`,
		`{"requestId":"toolu_01","resolve":{"decision":"deny","via":"terminal","reason":"not now"}}`,
		`{"requestId":"toolu_02","resolve":{"expired":"turn_end"}}`,
	}
	for i, w := range want {
		if h.body(i) != w {
			t.Errorf("body %d = %s\nwant      %s", i, h.body(i), w)
		}
	}
}

func TestControlEvents(t *testing.T) {
	t.Parallel()
	h, c := newHostAPI(t)
	h.answer(s1Host+"events", reply(t, 200, `{"ids":[18]}`))
	at := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	ids, err := c.PostControlEvents(t.Context(), "s1", []ControlEvent{{Key: "01JABC", Kind: "turn.start", At: at, Body: json.RawMessage(`{"turnId":"t3"}`)}})
	if err != nil || len(ids) != 1 || ids[0] != 18 {
		t.Fatalf("ids %v, %v", ids, err)
	}
	want := `{"events":[{"key":"01JABC","kind":"turn.start","body":{"turnId":"t3"},"at":"2026-12-01T10:00:00.000Z"}]}`
	if h.body(0) != want {
		t.Fatalf("events body %s\nwant        %s", h.body(0), want)
	}
	h.answer(s1Host+"events", reply(t, 400, `{"error":"kind bogus may not be posted by a host","code":"invalid_event","detail":"events[0]"}`))
	if _, err := c.PostControlEvents(t.Context(), "s1", []ControlEvent{{Key: "k", Kind: "bogus", At: at, Body: json.RawMessage(`{}`)}}); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("a refused batch = %v, want ErrInvalidEvent", err)
	}
}

func TestHostState(t *testing.T) {
	t.Parallel()
	h, c := newHostAPI(t)
	h.answer(s1Host+"state", reply(t, 200, `{"hostOnline":true}`))
	turn := "t3"
	st := HostState{HostID: "01JD3Y8K6V7Q2M3N4P5R6S7T8V", Machine: "mbp", Phase: "active", TurnID: &turn, WebControl: true,
		TerminalsAttached: 1, BackgroundTasks: []BackgroundTask{{ID: "bash_1", Command: "go test ./..."}},
		Commands: []HostCommand{{Name: "compact", Description: "Compact the conversation", Available: true}}, After: "wake",
		Subagents: []RunningSubagent{{ID: "task_1", Description: "Explore: find the race", Type: "Explore"}}, SubagentsRunning: 1,
		PermissionMode: "auto", Agent: &AgentInfo{Name: "claude-code", Version: "2.1.333", Model: "claude-haiku-5-5"}}
	if err := c.PostHostState(t.Context(), "s1", st); err != nil {
		t.Fatal(err)
	}
	want := `{"hostId":"01JD3Y8K6V7Q2M3N4P5R6S7T8V","machine":"mbp","phase":"active","turnId":"t3","webControl":true,` +
		`"terminalsAttached":1,"backgroundTasks":[{"id":"bash_1","command":"go test ./..."}],"subagentsRunning":1,` +
		`"commands":[{"name":"compact","description":"Compact the conversation","available":true}],"lastError":null,` +
		`"subagents":[{"id":"task_1","description":"Explore: find the race","type":"Explore"}],"permissionMode":"auto",` +
		`"agent":{"name":"claude-code","version":"2.1.333","model":"claude-haiku-5-5"},"after":"wake"}`
	if h.body(0) != want {
		t.Fatalf("state body\n%s\nwant\n%s", h.body(0), want)
	}
	h.answer(s1Host+"state", reply(t, 409, `{"error":"this session is already running on mbp-2","code":"host_connected","detail":"mbp-2"}`))
	err := c.PostHostState(t.Context(), "s1", st)
	if he, ok := errors.AsType[*HostConnectedError](err); !ok || he.Machine != "mbp-2" {
		t.Fatalf("PostHostState = %v, want a HostConnectedError on mbp-2", err)
	}
}

// Empty lists are sent as [], never null: an absent list would keep the
// stored one. An idle host's turnId is null.
func TestHostStateSendsEmptyLists(t *testing.T) {
	t.Parallel()
	h, c := newHostAPI(t)
	if err := c.PostHostState(t.Context(), "s1", HostState{HostID: "H", Machine: "m", Phase: "idle"}); err != nil {
		t.Fatal(err)
	}
	var v map[string]json.RawMessage
	if err := json.Unmarshal([]byte(h.body(0)), &v); err != nil {
		t.Fatal(err)
	}
	if string(v["backgroundTasks"]) != "[]" || string(v["commands"]) != "[]" || string(v["subagents"]) != "[]" || v["agent"] != nil || v["permissionMode"] != nil || string(v["lastError"]) != "null" || string(v["turnId"]) != "null" {
		t.Fatalf("state body %s", h.body(0))
	}
}
