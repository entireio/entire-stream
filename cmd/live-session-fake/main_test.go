package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestRunPostsEachSessionToItsV0Stream runs the tools scenario against a stub
// that acks everything, and checks each session gets its own stream URL.
func TestRunPostsEachSessionToItsV0Stream(t *testing.T) {
	var mu sync.Mutex
	paths := map[string]bool{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Events []event `json:"events"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		paths[r.URL.Path] = true
		mu.Unlock()
		fmt.Fprintf(w, `{"ack":%d}`, req.Events[len(req.Events)-1].Seq)
	}))
	t.Cleanup(srv.Close)

	out := &strings.Builder{}
	r := &runner{
		ctx: t.Context(), api: srv.URL + "/", repoID: "01REPO", token: testToken,
		client: srv.Client(), out: out, now: time.Now, sleep: func(time.Duration) {},
		viewerBase: "http://localhost:5173/et/dev/widget/live/",
	}
	if err := r.run("fake-1", "", toolsScenario); err != nil {
		t.Fatal(err)
	}

	stream := regexp.MustCompile(`^/api/v0/repos/01REPO/stream/sessions/(fake-1|fake-1-sub)/streams/[0-7][0-9A-HJKMNP-TV-Z]{25}/events$`)
	if len(paths) != 2 {
		t.Fatalf("posted to %v, want one stream per session", paths)
	}
	for p := range paths {
		if !stream.MatchString(p) {
			t.Fatalf("posted to %s", p)
		}
	}
	if !strings.Contains(out.String(), "viewer: http://localhost:5173/et/dev/widget/live/fake-1\n") {
		t.Fatalf("output %q does not print the viewer URL", out.String())
	}
}

// TestRunClosesAnInterruptedSessionAsDetached cancels the run mid-session and
// checks the stream still ends with a gapless session.close detached. Like
// entire-api, the stub ignores resent events at or below what it holds.
func TestRunClosesAnInterruptedSessionAsDetached(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var mu sync.Mutex
	var got []event
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Events []event `json:"events"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		for _, e := range req.Events {
			if e.Seq > int64(len(got)) {
				got = append(got, e)
			}
		}
		if len(got) >= 3 {
			cancel() // as Ctrl-C would, once a few events are in
		}
		ack := len(got)
		mu.Unlock()
		fmt.Fprintf(w, `{"ack":%d}`, ack)
	}))
	t.Cleanup(srv.Close)

	r := &runner{
		ctx: ctx, api: srv.URL, repoID: "01REPO", token: testToken,
		client: srv.Client(), out: io.Discard, now: time.Now, sleep: func(time.Duration) {},
	}
	if err := r.run("fake-1", "", basicScenario); err == nil {
		t.Fatal("an interrupted run returned no error")
	}
	mu.Lock()
	defer mu.Unlock()
	for i, e := range got {
		if e.Seq != int64(i+1) {
			t.Fatalf("seqs not gapless: event %d has seq %d", i, e.Seq)
		}
	}
	last := got[len(got)-1]
	if last.Kind != kindClose || last.Body["reason"] != "detached" {
		t.Fatalf("last event %s %v, want session.close detached", last.Kind, last.Body)
	}
}
