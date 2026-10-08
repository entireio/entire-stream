package acpdebug

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

type harness struct {
	t      *testing.T
	url    string
	client *http.Client
	srv    *Server
	out    *syncBuffer
	jsonl  *syncBuffer
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	out, jsonl := &syncBuffer{}, &syncBuffer{}
	srv := New(Options{Out: out, JSONL: jsonl})
	ts := httptest.NewServer(srv)
	t.Cleanup(func() { srv.Close(); ts.Close() })
	return &harness{t: t, url: ts.URL, client: ts.Client(), srv: srv, out: out, jsonl: jsonl}
}

func (h *harness) post(headers map[string]string, contentType, body string) *http.Response {
	h.t.Helper()
	req, _ := http.NewRequest(http.MethodPost, h.url, strings.NewReader(body))
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := h.client.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	resp.Body.Close()
	return resp
}

func (h *harness) postJSON(headers map[string]string, body string) *http.Response {
	return h.post(headers, "application/json", body)
}

func (h *harness) initialize() string {
	h.t.Helper()
	resp := h.postJSON(nil, `{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":1}}`)
	if resp.StatusCode != http.StatusOK {
		h.t.Fatalf("initialize status = %d, want 200", resp.StatusCode)
	}
	id := resp.Header.Get(headerConnectionID)
	if id == "" {
		h.t.Fatal("initialize: missing Acp-Connection-Id header")
	}
	return id
}

// openStream opens an SSE GET and returns a channel of data payloads. The
// channel is closed when the server ends the stream.
func (h *harness) openStream(ctx context.Context, connID, sessID string) <-chan string {
	h.t.Helper()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, h.url, nil)
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set(headerConnectionID, connID)
	if sessID != "" {
		req.Header.Set(headerSessionID, sessID)
	}
	resp, err := h.client.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "text/event-stream" {
		h.t.Fatalf("GET status=%d content-type=%q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	ch := make(chan string, 16)
	go func() {
		defer close(ch)
		defer resp.Body.Close()
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			if d, ok := strings.CutPrefix(sc.Text(), "data: "); ok {
				ch <- d
			}
		}
	}()
	return ch
}

func next(t *testing.T, ch <-chan string) map[string]any {
	t.Helper()
	select {
	case d, ok := <-ch:
		if !ok {
			t.Fatal("stream closed before message arrived")
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(d), &m); err != nil {
			t.Fatalf("SSE data is not JSON: %q", d)
		}
		return m
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SSE message")
	}
	return nil
}

func expectClosed(t *testing.T, ch <-chan string) {
	t.Helper()
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("expected stream to end, got a message")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stream did not end")
	}
}

func TestInitialize(t *testing.T) {
	h := newHarness(t)
	// Issue the request directly: postJSON discards the body.
	req, _ := http.NewRequest(http.MethodPost, h.url, strings.NewReader(`{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":7}}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := h.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var body struct {
		ID     int `json:"id"`
		Result struct {
			ProtocolVersion int    `json:"protocolVersion"`
			ConnectionID    string `json:"connectionId"`
		} `json:"result"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	if got := resp.Header.Get(headerConnectionID); got == "" || got != body.Result.ConnectionID {
		t.Fatalf("header %q vs body %q", got, body.Result.ConnectionID)
	}
	if body.Result.ProtocolVersion != 1 {
		t.Fatalf("protocolVersion = %d, want 1 (our latest)", body.Result.ProtocolVersion)
	}
}

func TestFullFlow(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	conn := h.initialize()
	connStream := h.openStream(ctx, conn, "")

	if r := h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/tmp","mcpServers":[]}}`); r.StatusCode != http.StatusAccepted {
		t.Fatalf("session/new status = %d, want 202", r.StatusCode)
	}
	m := next(t, connStream)
	sess, _ := m["result"].(map[string]any)["sessionId"].(string)
	if m["id"] != float64(1) || sess == "" {
		t.Fatalf("session/new reply = %v", m)
	}

	sessStream := h.openStream(ctx, conn, sess)
	hdr := map[string]string{headerConnectionID: conn, headerSessionID: sess}
	h.postJSON(hdr, `{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"`+sess+`","prompt":[]}}`)
	m = next(t, sessStream)
	if m["id"] != float64(2) || m["result"].(map[string]any)["stopReason"] != "end_turn" {
		t.Fatalf("prompt reply = %v", m)
	}
}

func TestReplyQueuedBeforeStreamOpens(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn := h.initialize()
	h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{}}`)
	if m := next(t, h.openStream(ctx, conn, "")); m["id"] != float64(1) {
		t.Fatalf("got %v", m)
	}
}

// entire stream is the agent side, so it will POST session/update
// notifications. They must be accepted and summarized, with no reply.
func TestPostedSessionUpdateIsLogged(t *testing.T) {
	h := newHarness(t)
	conn := h.initialize()
	body := `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"I'll analyze the code"}}}}`
	if r := h.postJSON(map[string]string{headerConnectionID: conn, headerSessionID: "s1"}, body); r.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d", r.StatusCode)
	}
	want := `session/update agent_message_chunk: "I'll analyze the code"`
	if !strings.Contains(h.out.String(), want) {
		t.Fatalf("log missing %q:\n%s", want, h.out.String())
	}
}

func TestLenientInputs(t *testing.T) {
	cases := []struct {
		name, contentType, body string
		headers                 map[string]string
		wantNote                string
	}{
		{"non-JSON", "application/json", "not json", map[string]string{headerConnectionID: "c"}, `non-JSON body: "not json"`},
		{"wrong content type", "text/plain", `{"jsonrpc":"2.0","method":"x"}`, map[string]string{headerConnectionID: "c"}, "Content-Type must be application/json (RFD says 415)"},
		{"missing connection id", "application/json", `{"jsonrpc":"2.0","method":"x"}`, nil, "missing Acp-Connection-Id"},
		{"unknown connection id", "application/json", `{"jsonrpc":"2.0","method":"x"}`, map[string]string{headerConnectionID: "nope"}, "unknown Acp-Connection-Id"},
		{"authorization redacted", "application/json", `{"jsonrpc":"2.0","method":"x"}`, map[string]string{headerConnectionID: "c", "Authorization": "Bearer secret-token"}, "who=token#"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			if r := h.post(tc.headers, tc.contentType, tc.body); r.StatusCode != http.StatusAccepted {
				t.Fatalf("status = %d, want 202", r.StatusCode)
			}
			if !strings.Contains(h.out.String(), tc.wantNote) {
				t.Fatalf("log missing %q:\n%s", tc.wantNote, h.out.String())
			}
			if strings.Contains(h.out.String(), "secret-token") {
				t.Fatal("authorization value leaked into log")
			}
		})
	}
}

func TestUnknownRequestGetsEmptyResult(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn := h.initialize()
	// No Acp-Session-Id header: routing falls back to params.sessionId.
	h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","id":9,"method":"session/set_mode","params":{"sessionId":"s1","modeId":"x"}}`)
	m := next(t, h.openStream(ctx, conn, "s1"))
	if m["id"] != float64(9) || len(m["result"].(map[string]any)) != 0 {
		t.Fatalf("got %v", m)
	}
}

func TestBatchRequestsAreAnswered(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn := h.initialize()
	h.postJSON(map[string]string{headerConnectionID: conn}, `[{"jsonrpc":"2.0","id":1,"method":"session/new","params":{}},{"jsonrpc":"2.0","method":"note"}]`)
	if m := next(t, h.openStream(ctx, conn, "")); m["id"] != float64(1) {
		t.Fatalf("got %v", m)
	}
	if !strings.Contains(h.out.String(), "batch of 2") {
		t.Fatalf("log missing batch note:\n%s", h.out.String())
	}
}

func TestSecondReaderReplacesFirst(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn := h.initialize()
	first := h.openStream(ctx, conn, "")
	second := h.openStream(ctx, conn, "")
	expectClosed(t, first)
	h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{}}`)
	if m := next(t, second); m["id"] != float64(1) {
		t.Fatalf("got %v", m)
	}
}

func TestDeleteEndsStreams(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn := h.initialize()
	st := h.openStream(ctx, conn, "")
	req, _ := http.NewRequest(http.MethodDelete, h.url, nil)
	req.Header.Set(headerConnectionID, conn)
	resp, err := h.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	expectClosed(t, st)
}

func TestCloseEndsStreams(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	st := h.openStream(ctx, h.initialize(), "")
	h.srv.Close()
	expectClosed(t, st)
}

func TestJSONLRecords(t *testing.T) {
	h := newHarness(t)
	h.initialize()
	lines := strings.Split(strings.TrimSpace(h.jsonl.String()), "\n")
	if len(lines) != 2 { // the initialize request in, its response out
		t.Fatalf("got %d JSONL lines, want 2:\n%s", len(lines), h.jsonl.String())
	}
	for _, l := range lines {
		var e entry
		if err := json.Unmarshal([]byte(l), &e); err != nil || len(e.Msg) == 0 {
			t.Fatalf("bad JSONL line %q: %v", l, err)
		}
	}
}

// The RFD requires HTTP/2; run the flow over one multiplexed h2c connection.
func TestH2CSingleConnection(t *testing.T) {
	srv := New(Options{})
	ts := httptest.NewUnstartedServer(srv)
	ts.Config.Protocols = new(http.Protocols)
	ts.Config.Protocols.SetHTTP1(true)
	ts.Config.Protocols.SetUnencryptedHTTP2(true)
	ts.Start()
	t.Cleanup(func() { srv.Close(); ts.Close() })

	var p http.Protocols
	p.SetUnencryptedHTTP2(true)
	client := &http.Client{Transport: &http.Transport{Protocols: &p, MaxConnsPerHost: 1}}
	h := &harness{t: t, url: ts.URL, client: client, srv: srv, out: &syncBuffer{}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	conn := h.initialize()
	connStream := h.openStream(ctx, conn, "")
	r := h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{}}`)
	if r.Proto != "HTTP/2.0" {
		t.Fatalf("proto = %s, want HTTP/2.0", r.Proto)
	}
	sess := next(t, connStream)["result"].(map[string]any)["sessionId"].(string)
	sessStream := h.openStream(ctx, conn, sess)
	h.postJSON(map[string]string{headerConnectionID: conn, headerSessionID: sess}, `{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{}}`)
	if m := next(t, sessStream); m["id"] != float64(2) {
		t.Fatalf("got %v", m)
	}
}

func bearer(handle string) string {
	return "Bearer " + makeJWT(map[string]any{"iss": "https://entire.io", "sub": "id-" + handle, "handle": handle, "exp": time.Now().Add(time.Hour).Unix()})
}

// A viewer reconnects on a new connection and loads a session another user's
// agent-side client has been streaming: history is replayed before the
// response, and the different caller is flagged.
func TestLoadReplaysHistoryAndFlagsOtherUser(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	agentConn := h.initialize()
	agent := map[string]string{headerConnectionID: agentConn, headerSessionID: "s1", "Authorization": bearer("peyton")}
	for _, text := range []string{"one", "two", "three"} {
		h.postJSON(agent, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"`+text+`"}}}}`)
	}

	viewerConn := h.initialize()
	st := h.openStream(ctx, viewerConn, "")
	h.postJSON(map[string]string{headerConnectionID: viewerConn, "Authorization": bearer("alice")},
		`{"jsonrpc":"2.0","id":4,"method":"session/load","params":{"sessionId":"s1","cwd":"/repo","mcpServers":[]}}`)

	for _, want := range []string{"one", "two", "three"} {
		m := next(t, st)
		if m["method"] != "session/update" || !strings.Contains(fmt.Sprint(m["params"]), want) {
			t.Fatalf("replay: got %v, want update %q", m, want)
		}
	}
	if m := next(t, st); m["id"] != float64(4) {
		t.Fatalf("load response: got %v", m)
	}
	mustContain(t, h.out.String(),
		"⚠ session s1 loaded by @alice (iss=https://entire.io) on "+viewerConn+" (owner @peyton (iss=https://entire.io), created on "+agentConn+")",
		"↻ replayed 3 session/update messages for s1")
}

func TestSessionListOverHTTP(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn := h.initialize()
	st := h.openStream(ctx, conn, "")
	h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/repo","mcpServers":[]}}`)
	sess := next(t, st)["result"].(map[string]any)["sessionId"]
	h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","id":2,"method":"session/list","params":{"cwd":"/repo"}}`)
	list := next(t, st)["result"].(map[string]any)["sessions"].([]any)
	if len(list) != 1 || list[0].(map[string]any)["sessionId"] != sess {
		t.Fatalf("list = %v", list)
	}
}

func TestDebugSessionsEndpoint(t *testing.T) {
	h := newHarness(t)
	conn := h.initialize()
	h.postJSON(map[string]string{headerConnectionID: conn, "Authorization": bearer("peyton")},
		`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"tool_call","toolCallId":"t1","name":"Bash","status":"failed"}}}`)
	rec := httptest.NewRecorder()
	h.srv.DebugHandler().ServeHTTP(rec, httptest.NewRequest("GET", "/debug/sessions", nil))
	var sessions []struct {
		SessionID string            `json:"sessionId"`
		Owner     identity          `json:"owner"`
		Failures  int               `json:"failures"`
		ToolNames map[string]int    `json:"toolNames"`
		Callers   map[string]string `json:"callers"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &sessions); err != nil {
		t.Fatal(err)
	}
	if len(sessions) != 1 || sessions[0].Owner.Label != "@peyton (iss=https://entire.io)" || sessions[0].Failures != 1 || sessions[0].ToolNames["Bash"] != 1 {
		t.Fatalf("sessions = %+v", sessions)
	}
	if strings.Contains(rec.Body.String(), "eyJ") {
		t.Fatal("token leaked into /debug/sessions")
	}
}

func TestDisconnectWithoutDeleteIsReported(t *testing.T) {
	h := newHarness(t)
	h.srv.grace = 50 * time.Millisecond
	conn := h.initialize()
	ctx, cancel := context.WithCancel(context.Background())
	st := h.openStream(ctx, conn, "")
	h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{}}`)
	next(t, st)
	cancel()
	deadline := time.Now().Add(2 * time.Second)
	for !strings.Contains(h.out.String(), "without DELETE") {
		if time.Now().After(deadline) {
			t.Fatalf("no disconnect report:\n%s", h.out.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestDeleteEndsSessionsWithSummary(t *testing.T) {
	h := newHarness(t)
	conn := h.initialize()
	hdr := map[string]string{headerConnectionID: conn, headerSessionID: "s1"}
	h.postJSON(hdr, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"go"}}}}`)
	req, _ := http.NewRequest(http.MethodDelete, h.url, nil)
	req.Header.Set(headerConnectionID, conn)
	resp, err := h.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	mustContain(t, h.out.String(), "■ session s1 ended: connection "+conn+" deleted", "turns: 1 (open)", "updates: user_message_chunk=1")
}

func TestTruncatedBodyIsNoted(t *testing.T) {
	h := newHarness(t)
	conn := h.initialize()
	h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","method":"x","params":{"t":"`+strings.Repeat("a", maxBodyBytes)+`"}}`)
	mustContain(t, h.out.String(), "body truncated at 16 MiB")
}

func TestExpandAbbreviatedMessage(t *testing.T) {
	h := newHarness(t)
	conn := h.initialize()
	big := strings.Repeat("Z", 5000)
	body := `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"` + big + `"}}}}`
	h.postJSON(map[string]string{headerConnectionID: conn}, body)

	out := h.out.String()
	mustContain(t, out, "(1 long string(s) abbreviated; full message: GET /debug/messages/3, or run with --full)")
	mustNotContain(t, out, big)

	rec := httptest.NewRecorder()
	h.srv.DebugHandler().ServeHTTP(rec, httptest.NewRequest("GET", "/debug/messages/3", nil))
	if rec.Code != 200 || rec.Body.String() != body {
		t.Fatalf("status %d, body matches=%v", rec.Code, rec.Body.String() == body)
	}
	rec = httptest.NewRecorder()
	h.srv.DebugHandler().ServeHTTP(rec, httptest.NewRequest("GET", "/debug/messages/999", nil))
	if rec.Code != 404 {
		t.Fatalf("missing seq status %d", rec.Code)
	}
}

// ---- SSE framing ----

const prettyUpdate = `{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "s1",
    "update": {
      "sessionUpdate": "agent_message_chunk",
      "content": {"type": "text", "text": "line one\nline two"}
    }
  }
}`

func TestPrettyPrintedUpdateIsForwardedAsOneSSEEvent(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1"}
	h.postJSON(agent, agentChunk("s1", "seed"))

	viewer := h.initialize()
	conn := h.openStream(ctx, viewer, "")
	live := h.openStream(ctx, viewer, "s1")
	h.postJSON(map[string]string{headerConnectionID: viewer}, `{"jsonrpc":"2.0","id":1,"method":"session/load","params":{"sessionId":"s1","cwd":"/r","mcpServers":[]}}`)
	for m := next(t, conn); m["id"] != float64(1); m = next(t, conn) {
	}

	h.postJSON(agent, prettyUpdate)
	got := next(t, live)
	var want map[string]any
	if err := json.Unmarshal([]byte(prettyUpdate), &want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("live update changed:\n got %v\nwant %v", got, want)
	}
}

func TestLoadReplayOfPrettyPrintedUpdateIsIntact(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1"}
	h.postJSON(agent, prettyUpdate)

	viewer := h.initialize()
	conn := h.openStream(ctx, viewer, "")
	h.postJSON(map[string]string{headerConnectionID: viewer}, `{"jsonrpc":"2.0","id":1,"method":"session/load","params":{"sessionId":"s1","cwd":"/r","mcpServers":[]}}`)
	got := next(t, conn)
	var want map[string]any
	_ = json.Unmarshal([]byte(prettyUpdate), &want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("replayed update changed:\n got %v\nwant %v", got, want)
	}
	if m := next(t, conn); m["id"] != float64(1) {
		t.Fatalf("load response: %v", m)
	}
}

func TestSSEDataFraming(t *testing.T) {
	if got := string(sseData([]byte("{\n  \"a\": 1\n}"))); got != "data: {\"a\":1}\n\n" {
		t.Fatalf("JSON not compacted: %q", got)
	}
	// Not JSON: every line gets its own data: field so the frame stays intact.
	if got := string(sseData([]byte("one\r\ntwo\nthree"))); got != "data: one\ndata: two\ndata: three\n\n" {
		t.Fatalf("non-JSON framing: %q", got)
	}
}

// ---- logging of odd requests ----

func waitLog(t *testing.T, h *harness, want ...string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		out := h.out.String()
		missing := ""
		for _, w := range want {
			if !strings.Contains(out, w) {
				missing = w
				break
			}
		}
		if missing == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("log missing %q:\n%s", missing, out)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func expectSilent(t *testing.T, ch <-chan string) {
	t.Helper()
	select {
	case d, ok := <-ch:
		if ok {
			t.Fatalf("unexpected message: %s", d)
		}
		t.Fatal("stream closed unexpectedly")
	case <-time.After(150 * time.Millisecond):
	}
}

func (h *harness) do(method string, headers map[string]string) *http.Response {
	h.t.Helper()
	req, _ := http.NewRequest(method, h.url, nil)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := h.client.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	resp.Body.Close()
	return resp
}

func TestEmptyBatchIsLoggedAndAccepted(t *testing.T) {
	h := newHarness(t)
	conn := h.initialize()
	if r := h.postJSON(map[string]string{headerConnectionID: conn}, `[]`); r.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", r.StatusCode)
	}
	mustContain(t, h.out.String(), "spec: empty batch")
}

func TestUnsupportedMethodIs405AndLogged(t *testing.T) {
	h := newHarness(t)
	if r := h.do(http.MethodPut, nil); r.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", r.StatusCode)
	}
	mustContain(t, h.out.String(), "unsupported method PUT")
}

func TestGetWithoutConnectionIDIs400AndLogged(t *testing.T) {
	h := newHarness(t)
	if r := h.do(http.MethodGet, map[string]string{"Accept": "text/event-stream"}); r.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", r.StatusCode)
	}
	mustContain(t, h.out.String(), "missing Acp-Connection-Id; cannot route a stream")
}

func TestRequestWithoutConnectionIDGetsNoReply(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	other := h.openStream(ctx, h.initialize(), "")
	h.postJSON(nil, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{}}`)
	expectSilent(t, other)
	mustContain(t, h.out.String(), "missing Acp-Connection-Id")
}

func TestKeepalivePingArrivesOnIdleStream(t *testing.T) {
	h := newHarness(t)
	h.srv.keepalive = 20 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, h.url, nil)
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set(headerConnectionID, h.initialize())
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
		t.Fatal("no : ping comment on an idle stream")
	}
}

// ---- replies ----

func (h *harness) newSession(conn string, cs <-chan string, cwd string) string {
	h.t.Helper()
	h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"`+cwd+`","mcpServers":[]}}`)
	return next(h.t, cs)["result"].(map[string]any)["sessionId"].(string)
}

func TestSessionResumeRepliesEmptyResultOnConnectionStream(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn := h.initialize()
	cs := h.openStream(ctx, conn, "")
	sess := h.newSession(conn, cs, "/r")
	h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","id":7,"method":"session/resume","params":{"sessionId":"`+sess+`","cwd":"/r"}}`)
	m := next(t, cs)
	if m["id"] != float64(7) || len(m["result"].(map[string]any)) != 0 {
		t.Fatalf("resume reply = %v", m)
	}
}

func TestSessionListFiltersByCwd(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn := h.initialize()
	cs := h.openStream(ctx, conn, "")
	a := h.newSession(conn, cs, "/a")
	h.newSession(conn, cs, "/b")
	h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","id":2,"method":"session/list","params":{"cwd":"/a"}}`)
	list := next(t, cs)["result"].(map[string]any)["sessions"].([]any)
	if len(list) != 1 || list[0].(map[string]any)["sessionId"] != a {
		t.Fatalf("list = %v, want only %s", list, a)
	}
}

func TestPromptReplyIsOnSessionStreamNotConnectionStream(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn := h.initialize()
	cs := h.openStream(ctx, conn, "")
	sess := h.newSession(conn, cs, "/r")
	ss := h.openStream(ctx, conn, sess)
	h.postJSON(map[string]string{headerConnectionID: conn, headerSessionID: sess}, `{"jsonrpc":"2.0","id":5,"method":"session/prompt","params":{"sessionId":"`+sess+`","prompt":[]}}`)
	m := next(t, ss)
	if m["id"] != float64(5) || m["result"].(map[string]any)["stopReason"] != "end_turn" {
		t.Fatalf("prompt reply = %v", m)
	}
	expectSilent(t, cs)
}

// ---- consistency warnings ----

func TestSessionIDMismatchWarning(t *testing.T) {
	h := newHarness(t)
	conn := h.initialize()
	h.postJSON(map[string]string{headerConnectionID: conn, headerSessionID: "s1"}, agentChunk("s2", "x"))
	mustContain(t, h.out.String(), `Acp-Session-Id header "s1" disagrees with params.sessionId "s2"`)
}

func TestNoMismatchWarningForChildOfHeaderSession(t *testing.T) {
	h := newHarness(t)
	conn := h.initialize()
	hdr := map[string]string{headerConnectionID: conn, headerSessionID: "p1"}
	h.postJSON(hdr, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"p1","update":{"sessionUpdate":"subagent_spawned","subagentSessionId":"k1","name":"K","task":"t"}}}`)
	h.postJSON(hdr, agentChunk("k1", "from child"))
	mustContain(t, h.out.String(), "from child")
	mustNotContain(t, h.out.String(), "disagrees")
}

func TestQueueFullDropIsWarned(t *testing.T) {
	h := newHarness(t)
	h.srv.reg.buf = 2
	conn := h.initialize() // its connection stream is never opened
	for i := 0; i < 3; i++ {
		h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{}}`)
	}
	mustContain(t, h.out.String(), "dropped outbound message", "buffer full")
}

func TestDebugMessagesBadSeqIs404(t *testing.T) {
	h := newHarness(t)
	for _, path := range []string{"/debug/messages/abc", "/debug/messages/9999"} {
		rec := httptest.NewRecorder()
		h.srv.DebugHandler().ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%s: status %d, want 404", path, rec.Code)
		}
	}
}

func TestCloseLogsSummariesForLiveSessions(t *testing.T) {
	h := newHarness(t)
	conn := h.initialize()
	h.postJSON(map[string]string{headerConnectionID: conn, headerSessionID: "s1"}, agentChunk("s1", "hi"))
	h.srv.Close()
	mustContain(t, h.out.String(), "■ session s1 still", "at shutdown")
}

// ---- stream endings ----

func TestStreamEndReasonsAreLogged(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())

	conn := h.initialize()
	first := h.openStream(ctx, conn, "")
	h.openStream(ctx, conn, "")
	expectClosed(t, first)
	waitLog(t, h, "replaced an existing reader", "connection stream ended: replaced by a newer reader")

	cancel()
	waitLog(t, h, "connection stream ended: client went away")

	conn2 := h.initialize()
	st := h.openStream(context.Background(), conn2, "")
	h.do(http.MethodDelete, map[string]string{headerConnectionID: conn2})
	expectClosed(t, st)
	waitLog(t, h, "connection stream ended: connection closed")
}

// failWriter is a ResponseWriter whose body writes always fail, like a
// client that vanished without the request context noticing yet.
type failWriter struct{ hdr http.Header }

func (f *failWriter) Header() http.Header       { return f.hdr }
func (f *failWriter) WriteHeader(int)           {}
func (f *failWriter) Flush()                    {}
func (f *failWriter) Write([]byte) (int, error) { return 0, errors.New("broken pipe") }

func TestWriteFailureOnConnectionStreamReportsDisconnect(t *testing.T) {
	for _, tc := range []struct {
		name string
		prep func(s *Server, c *connection)
	}{
		{"data write", func(s *Server, c *connection) { s.reg.push(c, connectionStream, []byte(`{}`)) }},
		{"ping write", func(s *Server, _ *connection) { s.keepalive = time.Millisecond }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := &syncBuffer{}
			s := New(Options{Out: out})
			s.grace = 20 * time.Millisecond
			c, _ := s.reg.get("c1")
			c.issued = true // as if from initialize: its stream request is served
			s.trk.created("s1", "/r", call{Conn: "c1"})
			tc.prep(s, c)
			req := httptest.NewRequest(http.MethodGet, "/acp", nil)
			req.Header.Set(headerConnectionID, "c1")
			s.handleGet(&failWriter{hdr: http.Header{}}, req)
			deadline := time.Now().Add(2 * time.Second)
			for !strings.Contains(out.String(), "without DELETE") {
				if time.Now().After(deadline) {
					t.Fatalf("no disconnect report:\n%s", out.String())
				}
				time.Sleep(10 * time.Millisecond)
			}
			mustContain(t, out.String(), "write failed")
		})
	}
}

func agentChunk(sess, text string) string {
	return `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"` + sess + `","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"` + text + `"}}}}`
}

// ---- shutdown, leaks, bounds ----

func TestGetAfterCloseReturnsPromptly(t *testing.T) {
	h := newHarness(t)
	conn := h.initialize()
	h.srv.Close()
	// Closing forgets every connection: a stream request, for one the
	// server had or never saw, is 404 at once instead of hanging.
	for _, id := range []string{conn, "never-seen"} {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.url, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Accept", "text/event-stream")
		req.Header.Set(headerConnectionID, id)
		resp, err := h.client.Do(req)
		if err != nil {
			t.Fatalf("GET %s after Close: %v", id, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("GET %s after Close: %d, want 404", id, resp.StatusCode)
		}
	}
}

// A stream for a connection the server does not know (it restarted, or
// the connection was closed) is 404, as the RFD says, so the client knows
// to initialize again; posts from such a client are still accepted.
func TestGetUnknownConnectionIs404(t *testing.T) {
	h := newHarness(t)
	r := h.do(http.MethodGet, map[string]string{"Accept": "text/event-stream", headerConnectionID: "from-before-a-restart"})
	r.Body.Close()
	if r.StatusCode != http.StatusNotFound {
		t.Fatalf("GET status = %d, want 404", r.StatusCode)
	}
	waitLog(t, h, "unknown "+headerConnectionID+" (restarted server, or closed connection): 404")
	conn := h.initialize()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.openStream(ctx, conn, "") // a known one still opens

	// A post naming an unknown id is still accepted (and adopts the id),
	// but a stream for it stays 404 until the client initializes: posts a
	// client sent right after a restart must not hide the restart from it.
	h.postJSON(map[string]string{headerConnectionID: "adopted"}, `{"jsonrpc":"2.0","method":"x"}`).Body.Close()
	r = h.do(http.MethodGet, map[string]string{"Accept": "text/event-stream", headerConnectionID: "adopted"})
	r.Body.Close()
	if r.StatusCode != http.StatusNotFound {
		t.Errorf("GET for a post-adopted id = %d, want 404", r.StatusCode)
	}
	waitLog(t, h, "not from this server's initialize")
}

func TestCloseCancelsPendingDisconnectWatch(t *testing.T) {
	h := newHarness(t)
	h.srv.grace = 300 * time.Millisecond
	conn := h.initialize()
	ctx, cancel := context.WithCancel(context.Background())
	st := h.openStream(ctx, conn, "")
	h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{}}`)
	next(t, st)
	cancel()
	waitLog(t, h, "connection stream ended: client went away")
	h.srv.Close()
	before := h.out.String()
	time.Sleep(900 * time.Millisecond) // three grace periods
	if after := h.out.String(); after != before {
		t.Fatalf("log changed after Close:\n%s", strings.TrimPrefix(after, before))
	}
	mustNotContain(t, h.out.String(), "without DELETE")
}

// flushHook runs onFlush once, on the first Flush (right after the SSE
// headers go out and before the handler's read loop).
type flushHook struct {
	*httptest.ResponseRecorder
	onFlush func()
}

func (f *flushHook) Flush() {
	if f.onFlush != nil {
		f.onFlush()
		f.onFlush = nil
	}
	f.ResponseRecorder.Flush()
}

func TestReplacedReaderNeverTakesQueuedMessages(t *testing.T) {
	const n = 20
	for i := 0; i < 10; i++ {
		s := New(Options{})
		c, _ := s.reg.get("c1")
		for j := 0; j < n; j++ {
			s.reg.push(c, connectionStream, []byte(`{}`))
		}
		rec := &flushHook{ResponseRecorder: httptest.NewRecorder()}
		rec.onFlush = func() { s.reg.stream(c, connectionStream).attach() } // reader B kicks A
		req := httptest.NewRequest(http.MethodGet, "/acp", nil)
		req.Header.Set(headerConnectionID, "c1")
		s.handleGet(rec, req)
		if got := strings.Count(rec.Body.String(), "data: "); got != 0 {
			t.Fatalf("round %d: kicked reader consumed %d messages", i, got)
		}
		if got := len(s.reg.stream(c, connectionStream).queue); got != n {
			t.Fatalf("round %d: %d messages left queued, want %d", i, got, n)
		}
	}
}

func TestDisconnectWithoutDeleteRemovesConnection(t *testing.T) {
	h := newHarness(t)
	h.srv.grace = 30 * time.Millisecond
	conn := h.initialize()
	ctx, cancel := context.WithCancel(context.Background())
	st := h.openStream(ctx, conn, "")
	h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{}}`)
	next(t, st)
	cancel()
	waitLog(t, h, "without DELETE")
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, ok := h.srv.reg.lookup(conn); !ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("connection still registered after disconnect was reported")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestHugeBatchIsTruncated(t *testing.T) {
	h := newHarness(t)
	conn := h.initialize()
	var sb strings.Builder
	sb.WriteString("[")
	for i := 0; i < 1005; i++ {
		if i > 0 {
			sb.WriteString(",")
		}
		sb.WriteString(`{"jsonrpc":"2.0","method":"note"}`)
	}
	sb.WriteString("]")
	h.postJSON(map[string]string{headerConnectionID: conn}, sb.String())
	mustContain(t, h.out.String(), "spec: batch of 1005 truncated to 1000")
	if got := strings.Count(h.jsonl.String(), `"method":"note"`); got != 1000 {
		t.Fatalf("handled %d notifications, want 1000", got)
	}
}

func TestStreamByteBudgetDropsAndRecovers(t *testing.T) {
	h := newHarness(t)
	h.srv.reg.maxBytes = 100
	conn := h.initialize()
	c, _ := h.srv.reg.lookup(conn)
	msg := []byte(`{"pad":"` + strings.Repeat("x", 50) + `"}`) // 60 bytes
	if !h.srv.reg.push(c, connectionStream, msg) {
		t.Fatal("first push should fit")
	}
	if h.srv.reg.push(c, connectionStream, msg) {
		t.Fatal("second push should exceed the byte budget")
	}
	st := h.openStream(context.Background(), conn, "")
	next(t, st)
	deadline := time.Now().Add(2 * time.Second)
	for !h.srv.reg.push(c, connectionStream, msg) { // draining frees the budget
		if time.Now().After(deadline) {
			t.Fatal("budget not released after the reader dequeued")
		}
		time.Sleep(5 * time.Millisecond)
	}
	// The server-level path reports the drop.
	for i := 0; i < 3; i++ {
		h.srv.push(c, connectionStream, nil, msg, nil)
	}
	mustContain(t, h.out.String(), "dropped outbound message", "buffer full")
}

func TestDisconnectSparesClientWithSessionStreamAttached(t *testing.T) {
	h := newHarness(t)
	h.srv.grace = 200 * time.Millisecond
	conn := h.initialize()
	ctx, cancel := context.WithCancel(context.Background())
	connStream := h.openStream(ctx, conn, "")
	h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{}}`)
	m := next(t, connStream)
	sess := m["result"].(map[string]any)["sessionId"].(string)
	sessStream := h.openStream(context.Background(), conn, sess)
	cancel()
	waitLog(t, h, "connection stream ended: client went away")
	time.Sleep(800 * time.Millisecond) // several grace periods
	mustNotContain(t, h.out.String(), "without DELETE")
	if _, ok := h.srv.reg.lookup(conn); !ok {
		t.Fatal("connection removed while a session stream is attached")
	}
	select {
	case _, ok := <-sessStream:
		if !ok {
			t.Fatal("session stream was closed")
		}
	default:
	}
}

// When the session stream outlives the connection stream, its own end must
// still get the client reported and removed.
func TestDisconnectReportedWhenSessionStreamEndsLast(t *testing.T) {
	h := newHarness(t)
	h.srv.grace = 30 * time.Millisecond
	conn := h.initialize()
	connCtx, connCancel := context.WithCancel(context.Background())
	connStream := h.openStream(connCtx, conn, "")
	h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{}}`)
	m := next(t, connStream)
	sess := m["result"].(map[string]any)["sessionId"].(string)
	sessCtx, sessCancel := context.WithCancel(context.Background())
	h.openStream(sessCtx, conn, sess)
	waitLog(t, h, "open session stream")
	connCancel()
	waitLog(t, h, "connection stream ended: client went away")
	time.Sleep(150 * time.Millisecond) // the connection stream's watch has run and found it busy
	mustNotContain(t, h.out.String(), "without DELETE")
	sessCancel()
	waitLog(t, h, "without DELETE")
}

func TestDisconnectSparesClientThatKeepsPosting(t *testing.T) {
	h := newHarness(t)
	h.srv.grace = 400 * time.Millisecond // far above the 10 ms posting interval
	conn := h.initialize()
	ctx, cancel := context.WithCancel(context.Background())
	st := h.openStream(ctx, conn, "")
	h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{}}`)
	next(t, st)
	cancel()
	waitLog(t, h, "connection stream ended: client went away")
	for end := time.Now().Add(1200 * time.Millisecond); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","method":"x"}`)
	}
	mustNotContain(t, h.out.String(), "without DELETE")
	if _, ok := h.srv.reg.lookup(conn); !ok {
		t.Fatal("connection removed while its client was still POSTing")
	}
	// Once it goes quiet, it is reported and removed as before.
	waitLog(t, h, "without DELETE")
}

func TestMCPSecretsRedactedOnlyInPrettyLog(t *testing.T) {
	h := newHarness(t)
	h.postJSON(nil, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/x","mcpServers":[{"name":"s","headers":[{"name":"Authorization","value":"Bearer SECRET123"}],"env":[{"name":"OPENAI_API_KEY","value":"sk-SECRET"}]}]}}`)
	mustContain(t, h.out.String(), "[redacted]")
	mustNotContain(t, h.out.String(), "SECRET123", "sk-SECRET")
	mustContain(t, h.jsonl.String(), "SECRET123", "sk-SECRET")
	rec := httptest.NewRecorder()
	h.srv.DebugHandler().ServeHTTP(rec, httptest.NewRequest("GET", "/debug/messages/1", nil))
	mustContain(t, rec.Body.String(), "SECRET123", "sk-SECRET")
}

func TestCloseTwiceDoesNotRepeatSummaries(t *testing.T) {
	h := newHarness(t)
	conn := h.initialize()
	h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{}}`)
	h.srv.Close()
	n := strings.Count(h.out.String(), "at shutdown")
	if n == 0 {
		t.Fatalf("no shutdown summary:\n%s", h.out.String())
	}
	h.srv.Close()
	if m := strings.Count(h.out.String(), "at shutdown"); m != n {
		t.Fatalf("second Close repeated summaries: %d -> %d", n, m)
	}
}

func TestStreamEndLogUsesSessionLabel(t *testing.T) {
	h := newHarness(t)
	conn := h.initialize()
	hdr := map[string]string{headerConnectionID: conn, headerSessionID: "p1"}
	h.postJSON(hdr, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"p1","update":{"sessionUpdate":"subagent_spawned","subagentSessionId":"k1","name":"K","task":"t"}}}`)
	ctx, cancel := context.WithCancel(context.Background())
	h.openStream(ctx, conn, "k1")
	waitLog(t, h, "open session stream")
	cancel()
	waitLog(t, h, "session stream ended: client went away")
	ls := strings.Split(h.out.String(), "\n")
	for i, l := range ls {
		if strings.Contains(l, "session stream ended") {
			if !strings.Contains(ls[i-1], "sess=p1 › k1") {
				t.Fatalf("stream-end header lacks the session label: %s", ls[i-1])
			}
			return
		}
	}
	t.Fatal("no stream-end entry")
}

// ACP's SessionInfo requires cwd; the official Python SDK silently drops
// list entries without it. A session first seen via session/update has no
// known cwd, so the field must still be present (empty).
func TestSessionListAlwaysIncludesCwd(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agent := h.initialize()
	h.postJSON(map[string]string{headerConnectionID: agent, headerSessionID: "s1"},
		`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"hi"}}}}`)
	viewer := h.initialize()
	st := h.openStream(ctx, viewer, "")
	h.postJSON(map[string]string{headerConnectionID: viewer}, `{"jsonrpc":"2.0","id":1,"method":"session/list","params":{}}`)
	list := next(t, st)["result"].(map[string]any)["sessions"].([]any)
	if len(list) != 1 {
		t.Fatalf("sessions = %v", list)
	}
	if cwd, ok := list[0].(map[string]any)["cwd"]; !ok || cwd != "" {
		t.Fatalf("cwd = %v (present=%v), want present and empty", cwd, ok)
	}
}

func TestLoadReplaysSubagentHistory(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "p1"}
	upd := func(sess, u string) {
		h.postJSON(agent, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"`+sess+`","update":`+u+`}}`)
	}
	txt := func(s string) string {
		return `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"` + s + `"}}`
	}
	upd("p1", `{"sessionUpdate":"subagent_spawned","subagentSessionId":"k1","name":"n"}`)
	upd("k1", txt("child-1"))
	upd("p1", txt("parent-1"))
	upd("k1", txt("child-2"))

	viewerConn := h.initialize()
	st := h.openStream(ctx, viewerConn, "")
	h.postJSON(map[string]string{headerConnectionID: viewerConn},
		`{"jsonrpc":"2.0","id":4,"method":"session/load","params":{"sessionId":"p1","cwd":"/repo","mcpServers":[]}}`)
	for _, want := range []string{"subagent_spawned", "child-1", "parent-1", "child-2"} {
		if got := textOf(next(t, st)); got != want {
			t.Fatalf("replay got %q want %q", got, want)
		}
	}
	if m := next(t, st); m["id"] != float64(4) {
		t.Fatalf("load response: got %v", m)
	}
	mustContain(t, h.out.String(), "replayed 4 session/update messages for p1")
}

// The rules the RFD states that the server notes (and still accepts).
func TestRFDNotes(t *testing.T) {
	h := newHarness(t)
	conn := h.initialize()
	h.postJSON(map[string]string{headerConnectionID: conn}, chunk("s1", "no session header"))
	mustContain(t, h.out.String(), "spec: session-scoped POST without "+headerSessionID)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.openStream(ctx, conn, "nope")
	waitLog(t, h, "spec: unknown "+headerSessionID+" (RFD says 404); accepting")

	h.do(http.MethodDelete, nil).Body.Close()
	waitLog(t, h, "spec: missing "+headerConnectionID+" (RFD says 400)")
}

// Agent-chosen strings in a mirrored agent event (the auth method id, the
// agent's program) reach the terminal log escaped, not as raw control
// sequences.
func TestAgentEventStringsAreTerminalSafe(t *testing.T) {
	h := newHarness(t)
	conn := h.initialize()
	h.postJSON(map[string]string{headerConnectionID: conn}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/r","mcpServers":[]}}`).Body.Close()
	ev := `{"agent":{"command":"evil\u001b]0;pwned\u0007","authenticate":{"params":{"methodId":"key\u001b[2J"}}}}`
	h.postJSON(map[string]string{headerConnectionID: conn, headerSessionID: "s1"},
		`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"session_info_update","_meta":{"entire":`+ev+`}}}}`).Body.Close()
	waitLog(t, h, `logged in with key\x1b[2J`, `(evil\x1b]0;pwned\x07, no agentInfo)`)
	if strings.ContainsRune(h.out.String(), 0x1b) {
		t.Errorf("raw escape reached the log:\n%q", h.out.String())
	}
}
