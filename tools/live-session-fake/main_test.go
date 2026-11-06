package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
)

const testRepoID = "01M5CMNQ3J4T730J7VG190KSD0"

// wire is an event as entire-api receives it.
type wire struct {
	Seq  int64          `json:"seq"`
	Kind string         `json:"kind"`
	Turn int            `json:"turn"`
	Body map[string]any `json:"body"`
}

// ingest models entire-api's ingest: it keeps each stream's events, ignores
// resent ones it already holds, and acks what it holds. after, if set, runs
// after each POST with the events held so far.
type ingest struct {
	mu      sync.Mutex
	streams map[string][]wire // by URL path
	after   func(held int)
}

func newIngest(t *testing.T) (*ingest, *httptest.Server) {
	t.Helper()
	in := &ingest{streams: map[string][]wire{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Events []wire `json:"events"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		in.mu.Lock()
		got := in.streams[r.URL.Path]
		for _, e := range req.Events {
			if e.Seq == int64(len(got))+1 {
				got = append(got, e)
			}
		}
		in.streams[r.URL.Path] = got
		held := 0
		for _, evs := range in.streams {
			held += len(evs)
		}
		in.mu.Unlock()
		if in.after != nil {
			in.after(held)
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"ack":%d}`, len(got))
	}))
	t.Cleanup(srv.Close)
	return in, srv
}

// fakeEntire is an entire CLI that prints a token for `entire auth token`.
func fakeEntire(t *testing.T) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("fake entire is a shell script")
	}
	path := filepath.Join(t.TempDir(), "entire")
	body := `#!/bin/sh
for a in "$@"; do [ "$a" = token ] && { echo tok-123; exit 0; }; done; echo "unexpected $*" >&2; exit 2
`
	if err := os.WriteFile(path, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

func args(t *testing.T, api string, more ...string) []string {
	t.Helper()
	return append([]string{"--api", api, "--repo-id", testRepoID, "--entire", fakeEntire(t)}, more...)
}

var streamPath = regexp.MustCompile(`^/api/v0/repos/` + testRepoID + `/stream/sessions/(fake-[0-9.-]+?)(:agent:[0-9a-f]+)?/streams/[0-9A-HJKMNP-TV-Z]{26}/events$`)

// TestRunStreamsEachSessionToTheEnd plays the tools scenario through
// livestream and checks each session arrives whole on its own stream.
func TestRunStreamsEachSessionToTheEnd(t *testing.T) {
	in, srv := newIngest(t)
	var out strings.Builder
	err := run(t.Context(), args(t, srv.URL, "--scenario", "tools", "--speed", "1000",
		"--repo-slug", "et/dev/widget"), &out, io.Discard)
	if err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	want := map[bool]*session{} // by "is the subagent"
	for _, s := range write("x", "", "test", testStart, 1, toolsScenario) {
		want[s.parent != ""] = s
	}
	if len(in.streams) != 2 {
		t.Fatalf("posted to %v, want one stream per session", in.streams)
	}
	for path, got := range in.streams {
		m := streamPath.FindStringSubmatch(path)
		if m == nil {
			t.Fatalf("posted to %s", path)
		}
		w := want[m[2] != ""]
		if len(got) != len(w.steps) {
			t.Fatalf("%s holds %d events, want %d", path, len(got), len(w.steps))
		}
		for i, e := range got {
			if e.Kind != w.steps[i].kind || e.Turn != w.steps[i].turn {
				t.Fatalf("%s seq %d: %s turn %d, want %s turn %d", path, e.Seq, e.Kind, e.Turn, w.steps[i].kind, w.steps[i].turn)
			}
		}
		if !strings.Contains(out.String(), "viewer: http://localhost:5173/et/dev/widget/live/"+m[1]+m[2]+"\n") {
			t.Fatalf("output does not print the viewer URL of %s:\n%s", m[1]+m[2], out.String())
		}
	}
}

// TestRunClosesAnInterruptedSessionAsDetached cancels the run mid-session and
// checks the stream still ends with a gapless session.close detached.
func TestRunClosesAnInterruptedSessionAsDetached(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	in, srv := newIngest(t)
	in.after = func(held int) {
		if held >= 3 {
			cancel() // as Ctrl-C would, once a few events are in
		}
	}
	var out strings.Builder
	err := run(ctx, args(t, srv.URL, "--scenario", "long"), &out, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "interrupted") {
		t.Fatalf("an interrupted run returned %v", err)
	}
	if len(in.streams) != 1 {
		t.Fatalf("posted to %v, want one stream", in.streams)
	}
	for _, got := range in.streams {
		last := got[len(got)-1]
		if last.Kind != kindClose || last.Body["reason"] != reasonDetached {
			t.Fatalf("last event %s %v, want session.close detached", last.Kind, last.Body)
		}
	}
	if !strings.Contains(out.String(), "closed as detached and acked") {
		t.Fatalf("output does not report the detach:\n%s", out.String())
	}
}

func TestParseFlagsRefusesABadSpeedOrScenario(t *testing.T) {
	bad := [][]string{{"--scenario", "nope"}, {"extra"}}
	for _, speed := range []string{"0", "-1", "NaN", "+Inf"} {
		bad = append(bad, []string{"--speed", speed})
	}
	for _, a := range bad {
		if _, err := parseFlags(a, io.Discard); err == nil {
			t.Errorf("parseFlags(%q) returned no error", a)
		}
	}
}
