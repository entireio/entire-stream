// Package followtest holds the fakes the agent packages' Follow tests share:
// a started session, the starter that records them, the reports collected
// and polling. It is imported by tests only.
package followtest

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// Session records what an agent package asks of one started session.
type Session struct {
	mu            sync.Mutex
	changed       int
	calls         []string // "ended", "flush", "stop", in order
	flushDeadline bool     // Flush had a context with a deadline
	hang          chan struct{}
}

func (s *Session) Changed() { s.mu.Lock(); s.changed++; s.mu.Unlock() }
func (s *Session) Ended()   { s.record("ended") }
func (s *Session) Stop()    { s.record("stop") }

func (s *Session) record(call string) {
	s.mu.Lock()
	s.calls = append(s.calls, call)
	s.mu.Unlock()
}

// Flush records the call and blocks on the starter's Hang, if any.
func (s *Session) Flush(ctx context.Context) error {
	s.mu.Lock()
	_, s.flushDeadline = ctx.Deadline()
	s.calls = append(s.calls, "flush")
	hang := s.hang
	s.mu.Unlock()
	if hang != nil {
		<-hang
	}
	return ctx.Err() //nolint:wrapcheck // a fake: tests compare it as is
}

// Changes is how many times Changed was called.
func (s *Session) Changes() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.changed
}

// Log is the calls other than Changed, comma-separated, and whether
// Flush had a deadline.
func (s *Session) Log() (calls string, deadline bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Join(s.calls, ","), s.flushDeadline
}

// Starter records every Start.
type Starter struct {
	Hang chan struct{} // given to every session's Flush
	Fail error         // when set, every Start fails with it

	mu       sync.Mutex
	starts   []sessionsource.Transcript
	sessions []*Session
}

func (f *Starter) Start(_ context.Context, t sessionsource.Transcript) (sessionsource.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.Fail != nil {
		return nil, f.Fail
	}
	s := &Session{hang: f.Hang}
	f.starts = append(f.starts, t)
	f.sessions = append(f.sessions, s)
	return s, nil
}

// Started is the transcripts and sessions started for id, in order.
func (f *Starter) Started(id string) ([]sessionsource.Transcript, []*Session) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var ts []sessionsource.Transcript
	var ss []*Session
	for i, t := range f.starts {
		if t.SessionID == id {
			ts = append(ts, t)
			ss = append(ss, f.sessions[i])
		}
	}
	return ts, ss
}

// Count is how many sessions were started.
func (f *Starter) Count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.starts)
}

// First is the first transcript started and its session.
func (f *Starter) First() (sessionsource.Transcript, *Session) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.starts[0], f.sessions[0]
}

// WaitFor polls cond until it holds, failing the test after 10 s.
func WaitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Reports collects Config.Report lines.
type Reports struct {
	mu    sync.Mutex
	lines []string
}

func (r *Reports) Add(line string) { r.mu.Lock(); r.lines = append(r.lines, line); r.mu.Unlock() }

// Count is how many lines contain s.
func (r *Reports) Count(s string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, l := range r.lines {
		if strings.Contains(l, s) {
			n++
		}
	}
	return n
}

// Find is the first line containing s, or "".
func (r *Reports) Find(s string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, l := range r.lines {
		if strings.Contains(l, s) {
			return l
		}
	}
	return ""
}

func (r *Reports) String() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.lines, "\n")
}
