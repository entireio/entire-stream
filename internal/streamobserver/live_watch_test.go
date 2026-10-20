package streamobserver

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestEventsDuringForwardingAreNotLost(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	blocked := make(chan struct{})
	release := make(chan struct{})
	messages := make(chan string, 128)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		text := string(body)
		if strings.Contains(text, `"method":"initialize"`) {
			w.Header().Set("Acp-Connection-Id", "c1")
		}
		messages <- text
		if strings.Contains(text, "block forwarding") {
			close(blocked)
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	ready := make(chan string, 1)
	go func() {
		done <- Run(ctx, Config{Repo: store.repo, ClaudeHome: store.home, Server: server.URL, Ready: func(s string) { ready <- s }, Report: func(string) {}})
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("observer failed to stop")
		}
		server.Close()
	})
	var endpoint string
	select {
	case endpoint = <-ready:
	case err := <-done:
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		t.Fatal("not ready")
	}
	hook := func(id, kind string) {
		t.Helper()
		if err := Forward(t.Context(), endpoint, Event{Repo: store.repo, SessionID: id, Transcript: filepath.Join(store.dir, id+".jsonl"), Kind: kind}); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"a", "b"} {
		writeTest(t, filepath.Join(store.dir, id+".jsonl"), "")
		hook(id, eventSessionStart)
		waitMessage(t, messages, `"readOnly":true`)
	}
	time.Sleep(1500 * time.Millisecond)
	writeTest(t, filepath.Join(store.dir, "a.jsonl"), "{\"type\":\"assistant\",\"message\":{\"content\":\"block forwarding\"}}\n")
	select {
	case <-blocked:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("forwarding never started")
	}
	// The sole read/forward loop is busy on a. A native write for dormant b and
	// a hook for a must both survive, rather than being dropped as 'already busy'.
	writeTest(t, filepath.Join(store.dir, "b.jsonl"), "{\"type\":\"assistant\",\"message\":{\"content\":\"wake dormant b\"}}\n")
	hook("a", eventTurnEnd)
	close(release)
	sawB, sawEnd := false, false
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for !sawB || !sawEnd {
		select {
		case m := <-messages:
			sawB = sawB || strings.Contains(m, "wake dormant b")
			sawEnd = sawEnd || strings.Contains(m, `"turnEnd"`)
		case <-timeout.C:
			t.Fatalf("lost busy notification: b=%v end=%v", sawB, sawEnd)
		}
	}
}

func TestReadBudgetContinuesWithoutMoreWrites(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	const records = 260
	row := "{\"type\":\"assistant\",\"message\":{\"content\":\"hello\"}}\n"
	data := strings.Repeat(row, records)
	path := filepath.Join(store.dir, testTranscriptName)
	writeTest(t, path, data)
	received := make(chan struct{}, records)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			t.Error(err)
			return
		}
		received <- struct{}{}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	out := &sink{url: server.URL, conn: "c", client: server.Client()}
	w := &watched{name: testTranscriptName, id: "s", store: store, decode: decodeLine}
	now := time.Now()
	w.wake(now)
	reads := 0
	for !w.nextRead.IsZero() {
		reads++
		if reads > 10 {
			t.Fatal("backlog left a permanent timer")
		}
		now = w.nextRead
		result, err := w.readChanges(t.Context(), out)
		if err != nil {
			t.Fatal(err)
		}
		w.afterRead(now, result)
	}
	if len(received) != records || w.offset != int64(len(data)) {
		t.Fatalf("read %d/%d records; offset=%d", len(received), records, w.offset)
	}
	// Rewriting the inode must be detected by the next directory notification's
	// read, rather than silently detaching the watcher or replaying old text.
	if err := os.Rename(path, path+".old"); err != nil {
		t.Fatal(err)
	}
	writeTest(t, path, data)
	if _, err := w.readChanges(t.Context(), out); err == nil {
		t.Fatal("replacement silently accepted")
	}
}
