package streamobserver

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const testRepoPath = "/repo"

func TestNativeSubagentHooksCarryOnlyIdentity(t *testing.T) {
	t.Parallel()
	received := make(chan string, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		received <- string(body)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	endpoint := server.URL + "#" + strings.Repeat("a", 64)
	for _, kind := range []string{eventSubagentStart, eventSubagentStop, eventStopFailure} {
		payload := map[string]any{"session_id": "parent", "cwd": testRepoPath, "transcript_path": "/parent.jsonl", "hook_event_name": kind, "agent_id": "a", "agent_type": testAgentType, "prompt": "PRIVATE", "last_assistant_message": "PRIVATE"} //nolint:goconst // Claude hook payload fields, unrelated to Pi's prompt entry ID.
		if kind != eventSubagentStart {
			payload["agent_transcript_path"] = "/parent/subagents/agent-a.jsonl"
		}
		data, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := HandleHook(t.Context(), strings.NewReader(string(data)), endpoint); err != nil {
			t.Fatal(err)
		}
		body := <-received
		var got Event
		if err := json.Unmarshal([]byte(body), &got); err != nil {
			t.Fatal(err)
		}
		want := kind
		if kind == eventStopFailure {
			want = eventSubagentStop
		}
		if got.Kind != want || got.AgentID != "a" || got.AgentType != testAgentType || got.SessionID != "parent" || got.Failed != (kind == eventStopFailure) || strings.Contains(body, "PRIVATE") {
			t.Fatalf("bad subagent metadata: %s", body)
		}
		if kind == eventSubagentStart && got.AgentTranscript != "" {
			t.Fatal("invented a start-hook transcript path")
		}
	}
	// Child-origin common hooks must not close or reopen the parent session.
	if err := HandleHook(t.Context(), strings.NewReader(`{"session_id":"parent","cwd":"/repo","transcript_path":"/parent.jsonl","hook_event_name":"Stop","agent_id":"a"}`), endpoint); err != nil {
		t.Fatal(err)
	}
	if len(received) != 0 {
		t.Fatal("forwarded a child Stop as a parent event")
	}
	if err := HandleHook(t.Context(), strings.NewReader(`{"session_id":"parent","cwd":"/repo","transcript_path":"/parent.jsonl","hook_event_name":"SubagentStop"}`), endpoint); err == nil {
		t.Fatal("accepted child hook without identity")
	}
}
