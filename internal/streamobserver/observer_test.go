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
	"strings"
	"testing"
	"time"
)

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
	handler := hookHandler(strings.Repeat("a", 64), "/repo", events, refused)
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
	if err == nil || time.Since(start) > time.Second {
		t.Fatalf("unbounded or successful delivery: %v", err)
	}
}

// waitMessageWithout waits like waitMessage, failing on any message before
// it that contains one of without.
func waitMessageWithout(t *testing.T, messages <-chan string, contains string, without ...string) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case m := <-messages:
			for _, w := range without {
				if strings.Contains(m, w) {
					t.Fatalf("unexpected message containing %s: %s", w, m)
				}
			}
			if strings.Contains(m, contains) {
				return
			}
		case <-deadline.C:
			t.Fatalf("no message containing %s", contains)
		}
	}
}

// appendTest appends without truncating: a reader must never see the file shrink.
func appendTest(t *testing.T, path, text string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(text); err != nil {
		t.Fatal(err)
	}
}

// fakeACP is an ACP endpoint that records every message it gets.
func fakeACP(t *testing.T) (url string, messages chan string) {
	t.Helper()
	messages = make(chan string, 512)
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
	t.Cleanup(server.Close)
	return server.URL, messages
}

// startClaudeObserver runs the observer on a Claude store against fakeACP;
// it returns the receiver endpoint, the store and the messages sent.
func startClaudeObserver(t *testing.T) (endpoint string, store *sessionStore, messages chan string) {
	t.Helper()
	store = newTestStore(t)
	url, messages := fakeACP(t)
	ready := make(chan string, 1)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Config{Repo: store.repo, ClaudeHome: store.home, Server: url, Ready: func(s string) { ready <- s }, Report: func(string) {}})
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	select {
	case endpoint = <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("not ready")
	}
	return endpoint, store, messages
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
	endpoint, store, messages := startClaudeObserver(t)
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

// A closed session ignores late events; started again (a resume, same id)
// it is announced again, so the server shows it live, and streams on from
// where it was read.
func TestRunReopensClosedSession(t *testing.T) {
	t.Parallel()
	endpoint, store, messages := startClaudeObserver(t)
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
	endpoint, store, messages := startClaudeObserver(t)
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
