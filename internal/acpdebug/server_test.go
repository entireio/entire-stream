package acpdebug

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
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
		{"wrong content type", "text/plain", `{"jsonrpc":"2.0","method":"x"}`, map[string]string{headerConnectionID: "c"}, "Content-Type should be application/json"},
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
