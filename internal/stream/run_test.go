package stream

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestQueueOverflowFailsTheStream(t *testing.T) {
	s := &stream{st: newStatus("codex", "x"), wake: make(chan struct{}, 1), fail: make(chan error, 1)}
	for range queueRecords + 1 { // nothing sends: the server is not keeping up
		s.emit(Record{Kind: kindCodexNotification, Payload: json.RawMessage(`{}`), Label: "x"})
	}
	select {
	case err := <-s.fail:
		if !strings.Contains(err.Error(), "overflow") {
			t.Fatal(err)
		}
	default:
		t.Fatal("overflow did not fail the stream")
	}
	s.emit(Record{Payload: json.RawMessage(`{}`)}) // after failure: ignored, never blocks
	if len(s.queue) != queueRecords {
		t.Fatalf("queue grew past its bound: %d", len(s.queue))
	}
}

func TestAmbiguousUploadIsDeliveryUnknownAndNotRetried(t *testing.T) {
	var posts atomic.Int32
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		posts.Add(1)
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Error("cannot hijack")
			return
		}
		c, _, err := hj.Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		_ = c.Close() // the connection drops after the request was sent
	}))
	defer hs.Close()
	rem := &remote{url: hs.URL, sessID: "s", closing: make(chan struct{})}
	rem.client, rem.stream = httpClients(false, nil)
	s := &stream{st: newStatus("codex", "x"), wake: make(chan struct{}, 1), fail: make(chan error, 1)}
	s.emit(Record{Kind: kindCodexNotification, Payload: json.RawMessage(`{}`), Label: "first"})
	s.emit(Record{Kind: kindCodexNotification, Payload: json.RawMessage(`{}`), Label: "second"})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s.sendLoop(ctx, rem)
	err := <-s.fail
	if !errors.Is(err, errDeliveryUnknown) || !strings.Contains(err.Error(), "unknown") {
		t.Fatalf("got %v", err)
	}
	v := s.st.Snapshot()
	if posts.Load() != 1 || v.Sent != 0 || v.Failed != 1 || v.Recent[len(v.Recent)-1].State != "UNKNOWN" {
		t.Fatalf("posts=%d view=%+v", posts.Load(), v)
	}
}
