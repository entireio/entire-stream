package streamobserver

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestMain(m *testing.M) {
	forwardTimeout = 2 * time.Second // the tests' Forward calls must not flake under load
	os.Exit(m.Run())
}

func TestDecodeLine(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, line, want string
		count            int
	}{
		{"user", `{"type":"user","message":{"content":"hello"}}`, "user_message_chunk", 1},
		{"text", `{"type":"assistant","message":{"content":[{"type":"text","text":"hi"}]}}`, "agent_message_chunk", 1},
		{"thought", `{"type":"assistant","message":{"content":[{"type":"thinking","thinking":"considering"}]}}`, "agent_thought_chunk", 1},
		{"tool", `{"type":"assistant","message":{"content":[{"type":"tool_use","id":"t1","name":"Read","input":{"file_path":"a"}}]}}`, "tool_call", 1},
		{"result", `{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"t1","content":"oops","is_error":true}]}}`, "tool_call_update", 1},
		{"progress", `{"type":"progress","data":{"text":"not a message"}}`, "", 0},
		{"meta", `{"type":"user","isMeta":true,"message":{"content":"hook context"}}`, "", 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := decodeLine([]byte(tc.line))
			if err != nil || len(got) != tc.count {
				t.Fatalf("got %v, %v", got, err)
			}
			if tc.count > 0 && got[0]["sessionUpdate"] != tc.want {
				t.Fatalf("got %v", got)
			}
			if tc.name == "result" && got[0]["status"] != "failed" {
				t.Fatalf("got %v", got)
			}
		})
	}
}

// An Agent result carries the subagent's id and totals from the record's
// toolUseResult; other tools' results never carry theirs.
func TestDecodeLineAgentResponse(t *testing.T) {
	t.Parallel()
	agent := `{"type":"user","toolUseResult":{"status":"completed","agentId":"af45","agentType":"Explore","totalTokens":19543,"totalDurationMs":3527,"totalToolUseCount":1,"usage":{"input_tokens":2,"output_tokens":152,"service_tier":"standard","inference_geo":"us"},"content":[{"type":"text","text":"secret"}],"prompt":"p"},"message":{"content":[{"type":"tool_result","tool_use_id":"t1","content":"done"}]}}`
	got, err := decodeLine([]byte(agent))
	if err != nil || len(got) != 1 {
		t.Fatalf("got %v, %v", got, err)
	}
	b, err := json.Marshal(got[0]["_meta"])
	if err != nil {
		t.Fatal(err)
	}
	want := `{"claudeCode":{"toolResponse":{"agentId":"af45","agentType":"Explore","status":"completed","totalDurationMs":3527,"totalTokens":19543,"totalToolUseCount":1,"usage":{"input_tokens":2,"output_tokens":152}}}}`
	if string(b) != want {
		t.Errorf("_meta = %s", b)
	}
	for _, other := range []string{`{"file":{"content":"secret"}}`, `{"agentId":null}`, `{"agentId":""}`, `{"agentId":7}`} {
		line := `{"type":"user","toolUseResult":` + other + `,"message":{"content":[{"type":"tool_result","tool_use_id":"t2","content":"x"}]}}`
		if got, err := decodeLine([]byte(line)); err != nil || got[0]["_meta"] != nil {
			t.Errorf("%s: meta = %v, %v", other, got, err)
		}
	}
}

func TestLocalURL(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{"https://example.com/acp", "http://localhost/acp", "http://127.0.0.1.evil/acp", "http://user@127.0.0.1/acp", "http://127.0.0.1/acp?q=1", "file:///etc/passwd"} {
		if err := validateLocalURL(raw); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
	for _, raw := range []string{"http://127.0.0.1:8787/acp", "http://[::1]:8787/acp"} {
		if err := validateLocalURL(raw); err != nil {
			t.Errorf("rejected %s: %v", raw, err)
		}
	}
}

func TestHookReceiver(t *testing.T) {
	t.Parallel()
	events := make(chan Event, 1)
	refused := make(chan struct{}, 1)
	handler := hookHandler(strings.Repeat("a", 64), "/repo", "", events, newPreviewBox(), refused)
	for _, tc := range []struct {
		name, token, origin, body string
		status                    int
	}{
		{"unauthenticated", "", "", `{}`, 403},
		{"browser", "Bearer " + strings.Repeat("a", 64), "http://evil.test", `{}`, 403},
		{"wrong repo", "Bearer " + strings.Repeat("a", 64), "", `{"repo":"/elsewhere","sessionId":"s","transcript":"/t"}`, 400},
		{"large", "Bearer " + strings.Repeat("a", 64), "", strings.Repeat("x", maxHookBytes+1), 400},
		{"valid", "Bearer " + strings.Repeat("a", 64), "", `{"repo":"/repo","sessionId":"s","transcript":"/t"}`, 202},
		{"full", "Bearer " + strings.Repeat("a", 64), "", `{"repo":"/repo","sessionId":"s","transcript":"/t"}`, 503},
	} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://127.0.0.1/hook", strings.NewReader(tc.body))
		req.Header.Set("Authorization", tc.token)
		req.Header.Set("Origin", tc.origin)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Errorf("%s: got %d want %d", tc.name, w.Code, tc.status)
		}
	}
	// Refusals are invisible to the agent: the observer is told, to report.
	select {
	case <-refused:
	default:
		t.Error("refusals not signalled")
	}
}

func TestRunHookToACP(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	dir := store.dir
	messages := make(chan string, 64)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		if strings.Contains(string(b), `"method":"initialize"`) {
			w.Header().Set("Acp-Connection-Id", "c1")
		}
		messages <- string(b)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	ready := make(chan string, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Config{Repo: store.repo, ClaudeHome: store.home, Server: server.URL, Ready: func(s string) { ready <- s }, Report: func(string) {}})
	}()
	var endpoint string
	select {
	case endpoint = <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("not ready")
	}
	path := filepath.Join(dir, "session1.jsonl")
	event := Event{Repo: store.repo, SessionID: "session1", Transcript: path, Kind: eventSessionStart}
	if err := Forward(t.Context(), endpoint, event); err != nil {
		t.Fatal(err)
	}
	waitMessage(t, messages, `"readOnly":true`)
	// Incomplete records must stay buffered. Let the bounded retries expire
	// before finishing the record: a filesystem notification must wake it.
	writeTest(t, path, `{"type":"user","message":{"content":"hello`)
	time.Sleep(1500 * time.Millisecond)
	for len(messages) > 0 {
		m := <-messages
		if strings.Contains(m, "user_message_chunk") {
			t.Fatal("published partial record")
		}
	}
	writeTest(t, path, "{\"type\":\"user\",\"message\":{\"content\":\"hello\"}}\n"+
		"{\"type\":\"assistant\",\"message\":{\"content\":[{\"type\":\"tool_use\",\"id\":\"tool1\",\"name\":\"Read\",\"input\":{}}]}}\n"+
		"{\"type\":\"user\",\"message\":{\"content\":[{\"type\":\"tool_result\",\"tool_use_id\":\"tool1\",\"content\":\"ok\"}]}}\n")
	// No tool/turn hook accompanies these writes.
	waitMessage(t, messages, `"user_message_chunk"`)
	waitMessage(t, messages, `"tool_call"`)
	waitMessage(t, messages, `"tool_call_update"`)
	event.Kind = eventTurnEnd
	if err := Forward(t.Context(), endpoint, event); err != nil {
		t.Fatal(err)
	}
	waitMessage(t, messages, `"turnEnd"`)
	// A repeated discovery does not replay transcript messages.
	if err := Forward(t.Context(), endpoint, event); err != nil {
		t.Fatal(err)
	}
	waitMessage(t, messages, `"turnEnd"`)
	select {
	case m := <-messages:
		t.Fatalf("unexpected duplicate: %s", m)
	case <-time.After(300 * time.Millisecond):
	}
	// The session end right after that turn's end doesn't end it again.
	event.Kind = eventSessionEnd
	if err := Forward(t.Context(), endpoint, event); err != nil {
		t.Fatal(err)
	}
	waitMessageWithout(t, messages, `"session/close"`, `"turnEnd"`)
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("observer did not stop")
	}
}

func writeTest(t *testing.T, path, text string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
}

func waitMessage(t *testing.T, messages <-chan string, contains string) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case m := <-messages:
			if !json.Valid([]byte(m)) {
				t.Fatalf("invalid JSON: %s", m)
			}
			if strings.Contains(m, contains) {
				return
			}
		case <-deadline.C:
			t.Fatalf("no message containing %s", contains)
			return
		}
	}
}

func TestForwardUnavailableIsBounded(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			t.Error(err)
			return
		}
		<-r.Context().Done()
	}))
	defer server.Close()
	start := time.Now()
	err := Forward(t.Context(), server.URL+"#"+strings.Repeat("a", 64), Event{})
	if err == nil || time.Since(start) > forwardTimeout+time.Second {
		t.Fatalf("unbounded or successful delivery: %v", err)
	}
}

func TestHookReceiverPi(t *testing.T) {
	t.Parallel()
	events := make(chan Event, 8)
	previews := newPreviewBox()
	handler := hookHandler(strings.Repeat("a", 64), "/repo", "", events, previews, nil)
	big := strings.Repeat("x", maxHookBytes)
	for _, tc := range []struct {
		name, body string
		status     int
	}{
		{"pi child without file", `{"agent":"pi","repo":"/repo","sessionId":"c","parent":"p","kind":"SessionStart"}`, 202},
		{"pi without file or parent", `{"agent":"pi","repo":"/repo","sessionId":"c","kind":"SessionStart"}`, 202}, // the observer reports it
		{"pi child with a bad id", `{"agent":"pi","repo":"/repo","sessionId":"c\n","parent":"p","kind":"SessionStart"}`, 400},
		{"pi child with a bad parent", `{"agent":"pi","repo":"/repo","sessionId":"c","parent":"../p","kind":"SessionStart"}`, 400},
		{"claude without file", `{"repo":"/repo","sessionId":"c","kind":"SessionStart"}`, 400},
		{"large message", `{"agent":"pi","repo":"/repo","sessionId":"c","parent":"p","kind":"Message","seq":1,"message":{"role":"user","content":"` + big + `"}}`, 202},
		{"large pi prompt", `{"agent":"pi","repo":"/repo","sessionId":"c","transcript":"/t","kind":"TurnStart","prompt":"` + big + `"}`, 202},
		{"large lifecycle", `{"agent":"pi","repo":"/repo","sessionId":"c","parent":"p","kind":"TurnEnd","message":"` + big + `"}`, 400},
		{"large claude message", `{"repo":"/repo","sessionId":"c","transcript":"/t","kind":"Message","message":"` + big + `"}`, 400},
		{"claude branch", `{"repo":"/repo","sessionId":"c","transcript":"/t","kind":"Branch","leaf":{"new":null}}`, 400},
		{"claude message", `{"repo":"/repo","sessionId":"c","transcript":"/t","kind":"Message","seq":1,"message":{}}`, 400},
		{"claude preview", `{"repo":"/repo","sessionId":"c","transcript":"/t","kind":"Preview","preview":{"key":"k","kind":"message"}}`, 400},
		{"preview without body", `{"agent":"pi","repo":"/repo","sessionId":"c","transcript":"/t","kind":"Preview"}`, 400},
	} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://127.0.0.1/hook", strings.NewReader(tc.body))
		req.Header.Set("Authorization", "Bearer "+strings.Repeat("a", 64))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Errorf("%s: got %d want %d", tc.name, w.Code, tc.status)
		}
	}
	// Previews never 503 and keep only the latest per session and key.
	for i := range 300 {
		body := fmt.Sprintf(`{"agent":"pi","repo":"/repo","sessionId":"s","transcript":"/t","kind":"Preview","preview":{"key":"k","kind":"message","text":"%d"}}`, i)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://127.0.0.1/hook", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+strings.Repeat("a", 64))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != 202 {
			t.Fatalf("preview %d: %d", i, w.Code)
		}
	}
	got := previews.take()
	if len(got) != 1 || got[0].Preview.Text != "299" {
		t.Fatalf("previews %v", got)
	}
}

func TestPreviewBoxBounds(t *testing.T) {
	t.Parallel()
	mk := func(session, text string) Event {
		return Event{SessionID: session, Preview: &Preview{Key: "k", Kind: "message", Text: text}}
	}
	b := newPreviewBox()
	for i := range 257 {
		b.put(mk(strconv.Itoa(i), "x"))
	}
	got := b.take()
	if len(got) != 256 {
		t.Fatalf("key cap: %d previews", len(got))
	}
	big := strings.Repeat("x", maxPreviewBytes/2)
	b.put(mk("a", big))
	b.put(mk("b", big))
	b.put(mk("c", "y"))     // new key over the byte bound
	b.put(mk("a", big+big)) // a replacement over the byte bound keeps the old one
	b.put(mk("a", "z"))     // a replacement within it is taken
	got = b.take()
	if len(got) != 2 {
		t.Fatalf("byte bound: %d previews", len(got))
	}
	for _, e := range got {
		if e.SessionID == "a" && e.Preview.Text != "z" {
			t.Fatalf("replacement: a holds %d bytes", len(e.Preview.Text))
		}
	}
	b.put(mk("c", "y"))
	if len(b.take()) != 1 {
		t.Fatal("take did not reset the byte count")
	}
}

func TestForwardRefusesOversizedEvent(t *testing.T) {
	t.Parallel()
	endpoint := "http://127.0.0.1:1/hook#" + strings.Repeat("a", 32)
	e := Event{Repo: "/repo", SessionID: "s", Agent: agentPi, Kind: eventMessage, Message: json.RawMessage(`"` + strings.Repeat("x", maxEventBytes) + `"`)}
	err := Forward(t.Context(), endpoint, e)
	if err == nil || !strings.Contains(err.Error(), "exceeds limit") {
		t.Fatalf("got %v", err)
	}
}

// Pi is optional: a Pi session folder that can't be watched at startup
// (here a symlink) is reported and Claude goes on.
func TestRunPiWatchFailureKeepsClaude(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	piHome := t.TempDir()
	if err := os.Symlink(t.TempDir(), filepath.Join(piHome, "sessions")); err != nil {
		t.Fatal(err)
	}
	url, messages := fakeACP(t)
	reports := make(chan string, 64)
	ready := make(chan string, 1)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Config{Repo: store.repo, ClaudeHome: store.home, PiHome: piHome, Server: url,
			Ready: func(s string) { ready <- s }, Report: func(m string) { reports <- m }})
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	var endpoint string
	select {
	case endpoint = <-ready:
	case err := <-done:
		done <- err // for the cleanup
		t.Fatalf("observer stopped: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("not ready")
	}
	if m := <-reports; !strings.HasPrefix(m, "Pi not observed: ") {
		t.Fatalf("report %q", m)
	}
	path := filepath.Join(store.dir, "session1.jsonl")
	writeTest(t, path, "{\"type\":\"user\",\"message\":{\"content\":\"hello\"}}\n")
	if err := Forward(t.Context(), endpoint, Event{Repo: store.repo, SessionID: "session1", Transcript: path, Kind: eventSessionStart}); err != nil {
		t.Fatal(err)
	}
	waitMessage(t, messages, `"user_message_chunk"`)
}

// startObserver runs the observer on a Claude and a Pi store against an ACP
// server whose every request fails with HTTP 500 once failing is set. It
// returns the receiver endpoint, the stores, the server and the messages it
// accepted, and Run's result.
func startObserver(t *testing.T, failing *atomic.Bool) (endpoint string, claude, pi *sessionStore, server *httptest.Server, messages chan string, done chan error) {
	t.Helper()
	claude = newTestStore(t)
	piHome := t.TempDir()
	pi, err := piStore(piHome, "", claude.repo)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(pi.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	messages = make(chan string, 512)
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		if failing.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if strings.Contains(string(b), `"method":"initialize"`) {
			w.Header().Set("Acp-Connection-Id", "c1")
		}
		messages <- string(b)
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(server.Close)
	ready := make(chan string, 1)
	ctx, cancel := context.WithCancel(t.Context())
	done = make(chan error, 1)
	go func() {
		done <- Run(ctx, Config{Repo: claude.repo, ClaudeHome: claude.home, PiHome: piHome, Server: server.URL,
			Ready: func(s string) { ready <- s }, Report: func(string) {}})
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("observer did not stop")
		}
	})
	select {
	case endpoint = <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("not ready")
	}
	return endpoint, claude, pi, server, messages, done
}

// sentText is a session/update's session id and its text content ("" when
// it carries none).
func sentText(t *testing.T, m string) (session, text string) {
	t.Helper()
	var u struct {
		Params struct {
			SessionID string `json:"sessionId"`
			Update    struct {
				Content struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"update"`
		} `json:"params"`
	}
	if err := json.Unmarshal([]byte(m), &u); err != nil {
		t.Fatalf("invalid JSON %v: %s", err, m)
	}
	return u.Params.SessionID, u.Params.Update.Content.Text
}

// Two Pi sessions and a Claude session written in turn, at once: each
// prompt reaches its own session, in order, and no other.
func TestRunConcurrentSessionsStayApart(t *testing.T) {
	t.Parallel()
	endpoint, claude, pi, _, messages, _ := startObserver(t, new(atomic.Bool))
	piA, piB := "0199a000-0000-7000-8000-00000000aa01", "0199a000-0000-7000-8000-00000000bb02"
	files := map[string]string{
		piA:        filepath.Join(pi.dir, "x_"+piA+".jsonl"),
		piB:        filepath.Join(pi.dir, "y_"+piB+".jsonl"),
		"session1": filepath.Join(claude.dir, "session1.jsonl"),
	}
	order := []string{piA, piB, "session1"}
	for _, id := range order {
		e := Event{Repo: claude.repo, SessionID: id, Transcript: files[id], Kind: eventSessionStart}
		writeTest(t, files[id], "")
		if id != "session1" {
			writeTest(t, files[id], `{"type":"session","version":3,"id":"`+id+`","cwd":"/repo"}`+"\n")
			e.Agent = agentPi
		}
		if err := Forward(t.Context(), endpoint, e); err != nil {
			t.Fatal(err)
		}
	}
	const rounds = 6
	for i := 1; i <= rounds; i++ {
		for _, id := range order {
			text := fmt.Sprintf("%s-%d", id, i)
			line := `{"type":"user","message":{"content":"` + text + `"}}`
			if id != "session1" {
				parent := "null"
				if i > 1 {
					parent = fmt.Sprintf(`"m%d"`, i-1)
				}
				line = fmt.Sprintf(`{"type":"message","id":"m%d","parentId":%s,"message":{"role":"user","content":%q,"timestamp":%d}}`, i, parent, text, i)
			}
			appendTest(t, files[id], line+"\n")
		}
		time.Sleep(10 * time.Millisecond) // let some rounds be read apart
	}
	got := map[string][]string{}
	for deadline := time.After(10 * time.Second); len(got[piA]) < rounds || len(got[piB]) < rounds || len(got["session1"]) < rounds; {
		select {
		case m := <-messages:
			if id, text := sentText(t, m); text != "" {
				got[id] = append(got[id], text)
			}
		case <-deadline:
			t.Fatalf("prompts received: %q", got)
		}
	}
	for _, id := range order {
		var want []string
		for i := 1; i <= rounds; i++ {
			want = append(want, fmt.Sprintf("%s-%d", id, i))
		}
		if strings.Join(got[id], " ") != strings.Join(want, " ") {
			t.Errorf("session %s got %q, want %q", id, got[id], want)
		}
	}
	if len(got) != len(order) {
		t.Errorf("prompts went to sessions %q", got)
	}
}

// The ACP server failing mid-stream stops the observer with an error naming
// the session (the command prints it); it neither hangs nor panics.
func TestRunStopsWhenServerFails(t *testing.T) {
	t.Parallel()
	for _, how := range []string{"errors", "gone"} {
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			failing := new(atomic.Bool)
			endpoint, claude, _, server, messages, done := startObserver(t, failing)
			path := filepath.Join(claude.dir, "session1.jsonl")
			if err := Forward(t.Context(), endpoint, Event{Repo: claude.repo, SessionID: "session1", Transcript: path, Kind: eventSessionStart}); err != nil {
				t.Fatal(err)
			}
			writeTest(t, path, "{\"type\":\"user\",\"message\":{\"content\":\"first\"}}\n")
			waitMessage(t, messages, `"first"`)
			want := "ACP endpoint: HTTP 500"
			if how == "errors" {
				failing.Store(true)
			} else {
				server.Close()
				want = "post ACP update"
			}
			appendTest(t, path, "{\"type\":\"user\",\"message\":{\"content\":\"second\"}}\n")
			select {
			case err := <-done:
				done <- err // for the cleanup
				if err == nil || !strings.Contains(err.Error(), "observe session session1: ") || !strings.Contains(err.Error(), want) {
					t.Fatalf("Run returned %v, want an error naming session1 and %q", err, want)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("observer did not stop after the server failed")
			}
		})
	}
}

func forwardAll(t *testing.T, endpoint string, events ...Event) {
	t.Helper()
	for _, e := range events {
		if err := Forward(t.Context(), endpoint, e); err != nil {
			t.Fatal(err)
		}
	}
}

// StopFailure and then SessionEnd at once: the session end must not turn
// the failed turn into end_turn, nor end it a second time.
func TestRunFailedTurnThenSessionEnd(t *testing.T) {
	t.Parallel()
	endpoint, store, _, _, messages, _ := startObserver(t, new(atomic.Bool))
	path := filepath.Join(store.dir, "session1.jsonl")
	writeTest(t, path, "{\"type\":\"user\",\"message\":{\"content\":\"hello\"}}\n")
	e := Event{Repo: store.repo, SessionID: "session1", Transcript: path, Kind: eventSessionStart}
	forwardAll(t, endpoint, e)
	waitMessage(t, messages, `"user_message_chunk"`)
	failed, end := e, e
	failed.Kind, failed.Failed = eventTurnEnd, true
	end.Kind = eventSessionEnd
	forwardAll(t, endpoint, failed, end)
	waitMessageWithout(t, messages, `"turnEnd":{"stopReason":"error"}`, `"end_turn"`)
	waitMessageWithout(t, messages, `"session/close"`, `"turnEnd"`)
}

// Stopping the observer closes the sessions it still watches, so they don't
// stay live on the server.
func TestRunStopClosesOpenSessions(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	messages := make(chan string, 512)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body) //nolint:errcheck // a short read shows as a missing message
		if strings.Contains(string(b), `"method":"initialize"`) {
			w.Header().Set("Acp-Connection-Id", "c1")
		}
		messages <- string(b)
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(server.Close)
	ready := make(chan string, 1)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Config{Repo: store.repo, ClaudeHome: store.home, Server: server.URL,
			Ready: func(s string) { ready <- s }, Report: func(string) {}})
	}()
	endpoint := <-ready
	for _, id := range []string{"open1", "ended1"} {
		path := filepath.Join(store.dir, id+".jsonl")
		writeTest(t, path, "{\"type\":\"user\",\"message\":{\"content\":\"hi\"}}\n")
		forwardAll(t, endpoint, Event{Repo: store.repo, SessionID: id, Transcript: path, Kind: eventSessionStart})
	}
	forwardAll(t, endpoint, Event{Repo: store.repo, SessionID: "ended1", Transcript: filepath.Join(store.dir, "ended1.jsonl"), Kind: eventSessionEnd})
	waitMessage(t, messages, `"session/close","params":{"sessionId":"ended1"}`)

	cancel()
	<-done
	closes := map[string]int{}
	for {
		select {
		case m := <-messages:
			var msg struct {
				Method string `json:"method"`
				Params struct {
					SessionID string `json:"sessionId"`
				} `json:"params"`
			}
			if json.Unmarshal([]byte(m), &msg) == nil && msg.Method == "session/close" {
				closes[msg.Params.SessionID]++
			}
			continue
		default:
		}
		break
	}
	if closes["open1"] != 1 {
		t.Fatalf("closes after stop = %v, want open1 once", closes)
	}
}

// A closed session ignores late events; started again (a resume, same id)
// it is announced again, so the server shows it live, and streams on from
// where it was read.
func TestRunReopensClosedSession(t *testing.T) {
	t.Parallel()
	endpoint, store, _, _, messages, _ := startObserver(t, new(atomic.Bool))
	path := filepath.Join(store.dir, "session1.jsonl")
	writeTest(t, path, "{\"type\":\"user\",\"message\":{\"content\":\"before\"}}\n")
	e := Event{Repo: store.repo, SessionID: "session1", Transcript: path}
	start, turnEnd, end := e, e, e
	start.Kind, turnEnd.Kind, end.Kind = eventSessionStart, eventTurnEnd, eventSessionEnd
	forwardAll(t, endpoint, start, end)
	waitMessage(t, messages, `"session/close"`)
	forwardAll(t, endpoint, turnEnd, start)
	waitMessageWithout(t, messages, `"readOnly":true`, `"turnEnd"`)
	appendTest(t, path, "{\"type\":\"user\",\"message\":{\"content\":\"after resume\"}}\n")
	waitMessageWithout(t, messages, "after resume", "before", `"replay"`, `"session/close"`)
}

// Closed sessions free their slot at the session limit.
func TestRunSessionLimitEvictsEnded(t *testing.T) {
	t.Parallel()
	endpoint, store, _, _, messages, _ := startObserver(t, new(atomic.Bool))
	event := func(i int, kind string) Event {
		id := fmt.Sprintf("session%d", i)
		return Event{Repo: store.repo, SessionID: id, Transcript: filepath.Join(store.dir, id+".jsonl"), Kind: kind}
	}
	for i := range maxSessions {
		forwardAll(t, endpoint, event(i, eventSessionStart), event(i, eventSessionEnd))
	}
	for range maxSessions {
		waitMessage(t, messages, `"session/close"`)
	}
	forwardAll(t, endpoint, event(maxSessions, eventSessionStart))
	waitMessage(t, messages, fmt.Sprintf(`"session%d"`, maxSessions))
}
