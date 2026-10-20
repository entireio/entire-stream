package acpdebug

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// ingestStub is entire-api's v0 ingest reduced to what the forwarder relies
// on: it keeps the events in order, acks the highest contiguous seq, and
// answers each POST from script when one is queued.
type ingestStub struct {
	t      *testing.T
	mu     sync.Mutex
	posts  [][]stubEvent
	events []stubEvent
	script []func(batch []stubEvent) (int, string)
}

type stubEvent struct {
	Seq  int64           `json:"seq"`
	TS   string          `json:"ts"`
	Kind string          `json:"kind"`
	Body json.RawMessage `json:"body"`
}

func (st *ingestStub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Events []stubEvent `json:"events"`
	}
	if r.Header.Get("Authorization") != "Bearer tok" {
		st.t.Errorf("Authorization = %q", r.Header.Get("Authorization"))
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		st.t.Errorf("decode POST: %v", err)
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	st.posts = append(st.posts, req.Events)
	if len(st.script) > 0 {
		next := st.script[0]
		st.script = st.script[1:]
		status, body := next(req.Events)
		w.WriteHeader(status)
		if _, err := io.WriteString(w, body); err != nil {
			st.t.Error(err)
		}
		return
	}
	for _, e := range req.Events {
		if e.Seq == int64(len(st.events))+1 {
			st.events = append(st.events, e)
		}
	}
	if err := json.NewEncoder(w).Encode(map[string]int64{"ack": int64(len(st.events))}); err != nil {
		st.t.Error(err)
	}
}

func (st *ingestStub) posted() [][]stubEvent {
	st.mu.Lock()
	defer st.mu.Unlock()
	return append([][]stubEvent(nil), st.posts...)
}

func (st *ingestStub) stored() []stubEvent {
	st.mu.Lock()
	defer st.mu.Unlock()
	return append([]stubEvent(nil), st.events...)
}

func msg(t *testing.T, raw string) message {
	t.Helper()
	var m message
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		t.Fatalf("bad fixture %s: %v", raw, err)
	}
	return m
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestForwardObserverSession feeds the forwarder what `entire stream` posts
// for one Claude turn (shapes from streamobserver's decodeLine and tail),
// and checks the events entire-api receives.
func TestForwardObserverSession(t *testing.T) {
	stub := &ingestStub{t: t}
	api := httptest.NewServer(stub)
	defer api.Close()
	var out syncBuffer
	f := newForwarder(ForwardOptions{API: api.URL, RepoID: "01M5DDRXRD0995NRRTHMWHBBBA", Token: "tok",
		ViewerBase: "http://web/et/dev/live-demo/live/", Out: &out})
	f.delay = time.Millisecond
	defer f.close()

	const sid = "6f1c2b9e-0d4a-4c51-9f3e-2a7b8c9d0e1f"
	upd := func(u string) message {
		return msg(t, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"`+sid+`","update":`+u+`}}`)
	}
	// An interactive client's session: never forwarded.
	f.observe("c2", "chat-1", msg(t, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"chat-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"hi"}}}}`))
	for _, u := range []string{
		`{"sessionUpdate":"session_info_update","_meta":{"entire":{"observer":{"readOnly":true}}}}`,
		`{"sessionUpdate":"session_info_update","_meta":{"entire":{"agent":{"initialize":{"agentInfo":{"name":"Claude Code (hooks)"}},"sessionParams":{"cwd":"/repo"}}}}}`,
		`{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"List the files"},"_meta":{"entire":{"recordId":"rec-user"}}}`,
		`{"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":"thinking"},"_meta":{"entire":{"recordId":"rec-a1"}}}`,
		`{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Let me "},"_meta":{"entire":{"recordId":"rec-a1"}}}`,
		`{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"look."},"_meta":{"entire":{"recordId":"rec-a1"}}}`,
		`{"sessionUpdate":"tool_call","toolCallId":"toolu_1","title":"Bash","kind":"other","status":"in_progress","rawInput":{"command":"ls"},"_meta":{"entire":{"recordId":"rec-a2"}}}`,
		`{"sessionUpdate":"session_info_update","_meta":{"entire":{"preview":{"key":"k","kind":"message","text":"draft"}}}}`,
		`{"sessionUpdate":"tool_call_update","toolCallId":"toolu_1","status":"completed","rawOutput":"README.md\ngo.mod","content":[{"type":"content","content":{"type":"text","text":"README.md\ngo.mod"}}],"_meta":{"entire":{"recordId":"rec-u2"}}}`,
		`{"sessionUpdate":"tool_call_update","toolCallId":"toolu_1","status":"completed","content":[{"type":"content","content":{"type":"text","text":"again"}}]}`,
		`{"sessionUpdate":"session_info_update","_meta":{"entire":{"turnEnd":{"stopReason":"end_turn"}}}}`,
	} {
		f.observe("c1", sid, upd(u))
	}
	f.observe("c1", sid, msg(t, `{"jsonrpc":"2.0","method":"session/close","params":{"sessionId":"`+sid+`"}}`))

	waitFor(t, "session.close", func() bool {
		ev := stub.stored()
		return len(ev) > 0 && ev[len(ev)-1].Kind == "session.close"
	})
	events := stub.stored()
	var kinds []string
	var recs []json.RawMessage
	for i, e := range events {
		if e.Seq != int64(i+1) {
			t.Fatalf("event %d has seq %d", i, e.Seq)
		}
		if _, err := time.Parse(time.RFC3339, e.TS); err != nil {
			t.Errorf("event %d ts %q: %v", i, e.TS, err)
		}
		kinds = append(kinds, e.Kind)
		if e.Kind == "records" {
			var body struct {
				Records []json.RawMessage `json:"records"`
			}
			if err := json.Unmarshal(e.Body, &body); err != nil {
				t.Fatal(err)
			}
			recs = append(recs, body.Records...)
		}
	}
	if got, want := strings.Join(kinds, " "), "session.open turn.start records records records records records turn.end session.close"; got != want {
		t.Fatalf("kinds:\n got %s\nwant %s", got, want)
	}
	if got := string(events[0].Body); got != `{"agent":"Claude Code (hooks)","cliVersion":"acp-forward"}` {
		t.Errorf("session.open body = %s", got)
	}
	if got := string(events[len(events)-1].Body); got != `{"reason":"ended"}` {
		t.Errorf("session.close body = %s", got)
	}

	// What the backend's fold needs: every op but message targets an
	// existing message, message and append carry ts, and the result targets
	// the message holding its tool_use.
	const opMessage = "message"
	toolMsg := map[string]string{}
	created := map[string]bool{}
	var stripped []map[string]any
	for i, raw := range recs {
		var r struct {
			Op        string  `json:"op"`
			ID        string  `json:"id"`
			ToolUseID string  `json:"toolUseId"`
			TS        *string `json:"ts"`
			Content   []struct {
				Type string `json:"type"`
				ID   string `json:"id"`
			} `json:"content"`
		}
		var m map[string]any
		if err := json.Unmarshal(raw, &r); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatal(err)
		}
		if r.Op != opMessage && !created[r.ID] {
			t.Errorf("record %d: %s targets unknown message %q", i, r.Op, r.ID)
		}
		if (r.Op == opMessage || r.Op == "append") && r.TS == nil {
			t.Errorf("record %d: %s without ts", i, r.Op)
		}
		if r.Op == opMessage {
			created[r.ID] = true
		}
		for _, b := range r.Content {
			if b.Type == "tool_use" {
				toolMsg[b.ID] = r.ID
			}
		}
		if r.Op == "result" && toolMsg[r.ToolUseID] != r.ID {
			t.Errorf("record %d: result on %q, but its tool_use is on %q", i, r.ID, toolMsg[r.ToolUseID])
		}
		delete(m, "ts")
		stripped = append(stripped, m)
	}
	got, err := json.Marshal(stripped)
	if err != nil {
		t.Fatal(err)
	}
	want := `[` +
		`{"content":[{"text":"List the files","type":"text"}],"id":"rec-user","op":"message","role":"user"},` +
		`{"content":[{"text":"Let me ","type":"text"}],"id":"rec-a1","op":"message","role":"assistant"},` +
		`{"content":[{"text":"look.","type":"text"}],"id":"rec-a1","op":"append"},` +
		`{"content":[{"id":"toolu_1","input":{"command":"ls"},"name":"Bash","type":"tool_use"}],"id":"rec-a1","op":"append"},` +
		`{"id":"rec-a1","op":"result","result":{"output":"README.md\ngo.mod","status":"success"},"toolUseId":"toolu_1"}]`
	if string(got) != want {
		t.Errorf("records:\n got %s\nwant %s", got, want)
	}
	for _, p := range stub.posted() {
		for _, e := range p {
			if strings.Contains(string(e.Body), "chat-1") || strings.Contains(string(e.Body), "thinking") || strings.Contains(string(e.Body), "draft") {
				t.Errorf("forwarded something it should skip: %s", e.Body)
			}
		}
	}
	if !strings.Contains(out.String(), "live: http://web/et/dev/live-demo/live/"+sid+"\n") {
		t.Errorf("no live link in log:\n%s", out.String())
	}
}

// TestLiveSender checks acks, a 5xx retry, a seq_gap resend from the
// server's ack, and that a 400 stops the stream with one log line.
func TestLiveSender(t *testing.T) {
	ack := func(n int) func([]stubEvent) (int, string) {
		return func([]stubEvent) (int, string) { return 200, `{"ack":` + strconv.Itoa(n) + `}` }
	}
	stub := &ingestStub{t: t, script: []func([]stubEvent) (int, string){
		func([]stubEvent) (int, string) { return 503, "unavailable" },
		func([]stubEvent) (int, string) { return 409, `{"ack":2,"code":"seq_gap"}` },
		ack(3),
		func([]stubEvent) (int, string) { return 400, `{"code":"invalid_records","message":"seq 4: bad"}` },
	}}
	api := httptest.NewServer(stub)
	defer api.Close()
	var logs syncBuffer
	s := newLiveSender(api.Client(), api.URL, "tok", time.Millisecond, func(format string, args ...any) {
		fmt.Fprintf(&logs, format+"\n", args...)
	})
	ev := func(seq int) json.RawMessage {
		return json.RawMessage(`{"seq":` + strconv.Itoa(seq) + `,"ts":"2026-10-20T10:00:00.000Z","kind":"turn.end","body":{}}`)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.run(t.Context(), time.Second)
	}()
	s.enqueue(false, ev(1), ev(2), ev(3))
	waitFor(t, "ack 3", func() bool { s.mu.Lock(); defer s.mu.Unlock(); return s.ack == 3 })
	s.enqueue(false, ev(4))
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("sender kept running after a 400")
	}
	s.enqueue(false, ev(5)) // ignored: the stream failed

	firstSeqs := []int64{}
	for _, p := range stub.posted() {
		firstSeqs = append(firstSeqs, p[0].Seq)
	}
	if got, want := fmt.Sprintf("%v", firstSeqs), "[1 1 3 4]"; got != want {
		t.Errorf("POSTs started at seqs %s, want %s (retry, seq_gap resend from ack 2, next)", got, want)
	}
	if n := strings.Count(logs.String(), "forwarding stopped"); n != 1 {
		t.Errorf("logged %d stops:\n%s", n, logs.String())
	}
	if !strings.Contains(logs.String(), "invalid_records") {
		t.Errorf("stop reason missing:\n%s", logs.String())
	}
}
