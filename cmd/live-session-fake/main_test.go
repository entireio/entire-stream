package main

import (
	"encoding/json"
	"fmt"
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
		ctx: t.Context(), api: srv.URL + "/", repoID: "01REPO", token: "tok",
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
