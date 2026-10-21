package streamobserver

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestSubagentWorktreeCwdDoesNotSelectTranscriptStore(t *testing.T) {
	t.Parallel()
	o, _ := newSubagentObserver(t)
	e := claudeChildEvent(o, "root", "a", eventSubagentStart)
	e.Repo = t.TempDir() // isolated subagent worktree, not the observer's checkout
	body, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	events := make(chan Event, 1)
	handler := hookHandler("token", o.cfg.Repo, events, newPreviewBox(), nil)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://127.0.0.1/hook", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer token")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, req)
	if response.Code != http.StatusAccepted {
		t.Fatalf("child worktree rejected: %d", response.Code)
	}
	if err := o.handle(t.Context(), <-events); err != nil {
		t.Fatal(err)
	}
	if o.sessions[sessionKey(agentClaude, childSessionID("root", "a"))].store.home != o.stores[agentClaude].home {
		t.Fatal("child cwd selected a different store")
	}
	// The same exception must not opt in independent root sessions elsewhere.
	e.Kind = eventSessionStart
	e.AgentID = ""
	body, err = json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	req = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://127.0.0.1/hook", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer token")
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, req)
	if response.Code != http.StatusBadRequest {
		t.Fatal("foreign root session accepted")
	}
}
