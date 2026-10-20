package streamobserver

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
)

func TestHookReceiverNormalizesPlatformPaths(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	events := make(chan Event, 1)
	handler := hookHandler("token", repo, "", events, newPreviewBox(), nil)
	// Git can return C:/repo while native Claude reports C:\repo on Windows.
	body, err := json.Marshal(Event{Repo: filepath.ToSlash(repo) + "/.", SessionID: "s", Transcript: filepath.Join(repo, "s.jsonl"), Kind: eventSessionStart})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://127.0.0.1/hook", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer token")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, req)
	if response.Code != http.StatusAccepted {
		t.Fatalf("equivalent path refused: %d", response.Code)
	}
}
