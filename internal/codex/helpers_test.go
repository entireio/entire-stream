package codex

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// Session IDs these tests use.
const (
	threadA = "01a17007-0000-7000-8000-00000000000a"
	threadB = "01a17007-0000-7000-8000-00000000000b"
	threadC = "01a17007-0000-7000-8000-00000000000c"
	threadD = "01a17007-0000-7000-8000-00000000000d"
	threadE = "01a17007-0000-7000-8000-00000000000e"
	threadF = "01a17007-0000-7000-8000-00000000000f"
)

// liveTUI is the session_meta of a session the 0.166 terminal TUI started
// (on Codex's daemon): source vscode, originator codex-tui.
const liveTUI = `"source":"vscode","originator":"codex-tui"`

// fresh is a UUIDv7 session ID made now (as Codex makes a new session's),
// set apart by n.
func fresh(n int) string { return idAt(time.Now(), n) }

// idAt is a UUIDv7 session ID made at time at, set apart by n.
func idAt(at time.Time, n int) string {
	ms := at.UnixMilli()
	return fmt.Sprintf("%08x-%04x-7000-8000-%012x", ms>>16, ms&0xffff, n)
}

// The session calls of an ended stream and of a stopped one.
const (
	callsEnded   = "ended,flush,stop"
	callsStopped = "stop"
)

// codexLabel is the CLI's agent name for Codex, Convert's line label.
const codexLabel = "Codex"

// reports collects Config.Report lines.
type reports struct {
	mu    sync.Mutex
	lines []string
}

func (r *reports) report(s string) { r.mu.Lock(); r.lines = append(r.lines, s); r.mu.Unlock() }

func (r *reports) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.lines)
}

func (r *reports) count(s string) int {
	n := 0
	for _, l := range r.all() {
		if strings.Contains(l, s) {
			n++
		}
	}
	return n
}

// fakeSession records what a follow asks of one started session.
type fakeSession struct {
	mu      sync.Mutex
	changed int
	calls   []string      // "ended", "flush", "stop", in order
	hang    chan struct{} // Flush waits for it (or its ctx) when set
}

func (s *fakeSession) Changed() { s.mu.Lock(); s.changed++; s.mu.Unlock() }
func (s *fakeSession) Ended()   { s.record("ended") }
func (s *fakeSession) Stop()    { s.record("stop") }

func (s *fakeSession) Flush(ctx context.Context) error {
	s.record("flush")
	if s.hang != nil {
		select {
		case <-s.hang:
		case <-ctx.Done():
		}
		return ctx.Err()
	}
	return nil
}

func (s *fakeSession) record(call string) {
	s.mu.Lock()
	s.calls = append(s.calls, call)
	s.mu.Unlock()
}

func (s *fakeSession) log() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Join(s.calls, ",")
}

func (s *fakeSession) changes() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.changed
}

// fakeStarter records every Start.
type fakeStarter struct {
	hang chan struct{} // given to every session's Flush
	// fail, when set, is called first: a non-nil result fails the Start,
	// which is then not recorded.
	fail     func(t sessionsource.Transcript) error
	mu       sync.Mutex
	starts   []sessionsource.Transcript
	sessions []*fakeSession
}

func (f *fakeStarter) Start(_ context.Context, t sessionsource.Transcript) (sessionsource.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		if err := f.fail(t); err != nil {
			return nil, err
		}
	}
	s := &fakeSession{hang: f.hang}
	f.starts = append(f.starts, t)
	f.sessions = append(f.sessions, s)
	return s, nil
}

func (f *fakeStarter) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.starts)
}

func (f *fakeStarter) first() (sessionsource.Transcript, *fakeSession) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.starts[0], f.sessions[0]
}

// of is every Start of session id, in order.
func (f *fakeStarter) of(id string) ([]sessionsource.Transcript, []*fakeSession) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var ts []sessionsource.Transcript
	var ss []*fakeSession
	for i, t := range f.starts {
		if t.SessionID == id {
			ts, ss = append(ts, t), append(ss, f.sessions[i])
		}
	}
	return ts, ss
}

// last is the transcript and session of the last Start: the stream as it
// reads now (a switch to a session's log starts it again).
func (f *fakeStarter) last() (sessionsource.Transcript, *fakeSession) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.starts[len(f.starts)-1], f.sessions[len(f.sessions)-1]
}

// waitLimit bounds waitFor: what it waits for comes at once on an idle
// machine, so the limit only says when to give up; under -race on a loaded
// machine (a full check beside other builds) 5 s was seen to run out.
const waitLimit = 30 * time.Second

// waitFor polls cond until it holds, failing after waitLimit.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitLimit)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// locateChild is locateChildIn, listing Codex's day folders.
func locateChild(cfg Config, thread string, spawned time.Time, launcher string) (Rollout, error) {
	return locateChildIn(cfg, thread, spawned, launcher, func(day string) ([]fs.DirEntry, error) {
		return readDayFolder(cfg.CodexHome, day)
	})
}

// skipUnreadable skips a test that makes a file unreadable with its mode
// (chmod 0): root reads it whatever the mode, and on Windows the mode only
// sets read-only.
func skipUnreadable(t *testing.T) {
	t.Helper()
	switch {
	case runtime.GOOS == "windows":
		t.Skip("on Windows mode 0 leaves a file readable")
	case os.Geteuid() == 0:
		t.Skip("root reads whatever the mode")
	}
}
