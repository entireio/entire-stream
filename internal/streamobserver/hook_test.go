package streamobserver

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestNativeHookMetadataOnly(t *testing.T) {
	t.Parallel()
	received := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		received <- string(b)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	endpoint := server.URL + "#" + strings.Repeat("a", 64)
	for name, want := range map[string]string{eventSessionStart: eventSessionStart, "UserPromptSubmit": eventTurnStart, "Stop": eventTurnEnd, "StopFailure": eventTurnEnd, eventSessionEnd: eventSessionEnd} {
		data, err := json.Marshal(map[string]any{"session_id": "s1", "transcript_path": "/transcript", "cwd": "/repo", "hook_event_name": name, "prompt": "PRIVATE PROMPT", "last_assistant_message": "PRIVATE ANSWER"})
		if err != nil {
			t.Fatal(err)
		}
		if err := HandleHook(t.Context(), strings.NewReader(string(data)), io.Discard, endpoint); err != nil {
			t.Fatal(err)
		}
		body := <-received
		var got Event
		if err := json.Unmarshal([]byte(body), &got); err != nil {
			t.Fatal(err)
		}
		if got.Kind != want || got.Failed != (name == "StopFailure") || strings.Contains(body, "PRIVATE") {
			t.Fatalf("unexpected metadata: %s", body)
		}
	}
}

type panicReader struct{}

func (panicReader) Read([]byte) (int, error) { panic("no-opt-in hook read stdin") }

func TestHookWithoutOptInDoesNothing(t *testing.T) {
	t.Parallel()
	if err := HandleHook(t.Context(), panicReader{}, io.Discard, ""); err != nil {
		t.Fatal(err)
	}
}
