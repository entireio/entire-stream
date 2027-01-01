package grok

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// fakeStream is a Starter and the one session it starts. It logs what Follow
// asks of them and reports.
type fakeStream struct {
	mu      sync.Mutex
	fail    error
	started []sessionsource.Transcript
	log     []string
}

func (f *fakeStream) add(line string) { f.mu.Lock(); f.log = append(f.log, line); f.mu.Unlock() }

func (f *fakeStream) Start(_ context.Context, t sessionsource.Transcript) (sessionsource.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return nil, f.fail
	}
	f.started = append(f.started, t)
	return f, nil
}

func (f *fakeStream) Changed()                    { f.add("changed") }
func (f *fakeStream) Ended()                      { f.add("ended") }
func (f *fakeStream) Flush(context.Context) error { f.add("flushed"); return nil }
func (f *fakeStream) Stop()                       { f.add("stopped") }

// count is how many log lines contain s.
func (f *fakeStream) count(s string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return strings.Count(strings.Join(f.log, "\n"), s)
}

func (f *fakeStream) waitFor(t *testing.T, s string, n int) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); f.count(s) < n; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%q not seen %d times in %q", s, n, f.log)
		}
	}
}

// follow runs Follow on s. end ends the session and waits for Follow.
func follow(t *testing.T, cfg Config, s Session, f *fakeStream) (end func()) {
	t.Helper()
	cfg.Report = f.add
	ended, done := make(chan struct{}), make(chan error, 1)
	go func() { done <- Follow(t.Context(), cfg, s, f, ended) }()
	return func() {
		t.Helper()
		close(ended)
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Follow: %v", err)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("Follow did not return")
		}
	}
}

// eachGrok runs test for a new session of Grok 1 and of Grok 2.
func eachGrok(t *testing.T, test func(t *testing.T, cfg Config, s Session)) {
	t.Helper()
	for name, grok2 := range map[string]bool{"grok 1": false, "grok 2": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg := testConfig(t)
			cfg.Grok2 = grok2
			s, err := Expect(cfg, cfg.Repo, freshID)
			if err != nil {
				t.Fatal(err)
			}
			test(t, cfg, s)
		})
	}
}

func create(t *testing.T, file string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		t.Fatal(err)
	}
	write(t, file, "{}\n")
}

// A new session's file doesn't exist yet: Follow waits for it, follows it also
// when it is replaced, and at the end ends, flushes and stops the stream.
func TestFollowWaitsForTheFileAndEnds(t *testing.T) {
	t.Parallel()
	eachGrok(t, func(t *testing.T, cfg Config, s Session) {
		t.Helper()
		f := &fakeStream{}
		end := follow(t, cfg, s, f)
		f.waitFor(t, "Waiting for Grok session file "+s.File, 1)
		create(t, s.File)
		f.waitFor(t, "Streaming Grok session", 1)
		seen := f.count("changed")
		write(t, s.File+".new", "{}\n{}\n")
		if err := os.Rename(s.File+".new", s.File); err != nil {
			t.Fatal(err)
		}
		f.waitFor(t, "changed", seen+1)
		end()
		if got := strings.Join(f.log[len(f.log)-4:], ","); got != "ended,flushed,Grok session "+freshID+" ended,stopped" {
			t.Errorf("at the end: %s", got)
		}
		tr := f.started[0]
		if tr.SessionID != freshID || tr.RewritesInPlace != cfg.Grok2 || (tr.Unfinished != nil) != cfg.Grok2 || (tr.Edits == nil) != cfg.Grok2 {
			t.Errorf("started %+v", tr)
		}
	})
}

// A file that can't be streamed is refused once however often it is written,
// and a session that never wrote one is reported.
func TestFollowReportsWhatItDidNotStream(t *testing.T) {
	t.Parallel()
	eachGrok(t, func(t *testing.T, cfg Config, s Session) {
		t.Helper()
		f := &fakeStream{}
		follow(t, cfg, s, f)()
		f.waitFor(t, "was not written", 1)

		f = &fakeStream{fail: errors.New("no space")}
		create(t, s.File)
		end := follow(t, cfg, s, f)
		f.waitFor(t, NotStreaming, 1)
		write(t, s.File, "{}\n{}\n")
		end()
		f.waitFor(t, "was refused", 1)
		if n := f.count(NotStreaming); n != 1 || f.count("ended") != 0 {
			t.Errorf("refused %d times: %q", n, f.log)
		}
	})
}

func TestUnfinished(t *testing.T) {
	t.Parallel()
	for line, want := range map[string]bool{
		`{"role":"assistant","message":{"content":[{"type":"text","text":"a"},{"type":"tool_use","name":"Shell"}]}}`: true,
		`{"role":"assistant","message":{"content":[{"type":"text","text":"a"}]}}`:                                    false,
		`{"role":"user","message":{"content":[{"type":"text","text":"tool_use"}]}}`:                                  false,
		`{`: false,
	} {
		if got := unfinished([]byte(line + "\n")); got != want {
			t.Errorf("unfinished(%s) = %v", line, got)
		}
	}
}
