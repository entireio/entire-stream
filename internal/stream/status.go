package stream

import (
	"fmt"
	"sync"
	"time"
)

// Stream states shown to the operator.
const (
	StreamConnecting = "CONNECTING"
	StreamWaiting    = "WAITING FOR NEXT TURN"
	StreamStreaming  = "STREAMING"
	StreamError      = "ERROR / INCOMPLETE"
	StreamStopped    = "STOPPED"
)

// recentLimit bounds the recent-activity tail.
const recentLimit = 10

// Status is the live state of one stream, written by the capture and send
// loops and read by the status screen. It holds counters and a short tail,
// never the records themselves.
type Status struct {
	mu       sync.Mutex
	v        View
	onChange func(View, *Event) // non-TTY output: called after each change
}

// View is a copy of a stream's state.
type View struct {
	Provider, SourceID, Cwd  string
	RemoteID, Server, Viewer string
	SourceVersion            string

	Stream     string
	Started    time.Time
	LastError  string
	StopReason string

	Source       string // e.g. "daemon attached", "hook receiver ready"
	LastSourceAt time.Time

	ACP      string // connecting, connected, disconnected, closed
	ACPError string

	Session   string // unknown, idle, turn active, waiting for approval, ...
	SessionAt time.Time

	Sent, Pending, Failed int
	Bytes                 int64
	LastSend              time.Time

	Recent []Event
}

// Event is one line of the recent-activity tail.
type Event struct {
	Time    time.Time
	State   string // SENT, ERROR, UNKNOWN, DROPPED, INFO
	Kind    string // native event kind
	Preview string
}

func newStatus(provider, sourceID string) *Status {
	return &Status{v: View{Provider: provider, SourceID: sourceID, Stream: StreamConnecting, Started: time.Now(),
		ACP: "connecting", Session: "unknown", Source: "connecting"}}
}

// update applies f under the lock and reports the change.
func (s *Status) update(f func(*View)) {
	s.mu.Lock()
	f(&s.v)
	snap, cb := s.snapshotLocked(), s.onChange
	s.mu.Unlock()
	if cb != nil {
		cb(snap, nil)
	}
}

// event appends to the recent tail.
func (s *Status) event(state, kind, preview string) {
	ev := Event{Time: time.Now(), State: state, Kind: kind, Preview: preview}
	s.mu.Lock()
	s.v.Recent = append(s.v.Recent, ev)
	if len(s.v.Recent) > recentLimit {
		s.v.Recent = s.v.Recent[len(s.v.Recent)-recentLimit:]
	}
	snap, cb := s.snapshotLocked(), s.onChange
	s.mu.Unlock()
	if cb != nil {
		cb(snap, &ev)
	}
}

// Snapshot returns a copy of the current state.
func (s *Status) Snapshot() View {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.snapshotLocked()
}

// OnChange sets the function called after each change.
func (s *Status) OnChange(f func(View, *Event)) {
	s.mu.Lock()
	s.onChange = f
	s.mu.Unlock()
}

func (s *Status) snapshotLocked() View {
	c := s.v
	c.Recent = append([]Event(nil), s.v.Recent...)
	return c
}

// setSession records an explicitly observed session state.
func (s *Status) setSession(state string) {
	s.update(func(v *View) { v.Session, v.SessionAt = state, time.Now() })
}

// sourceEvent records that the source just produced something.
func (s *Status) sourceEvent() {
	s.update(func(v *View) { v.LastSourceAt = time.Now() })
}

// ago renders a time as "3s ago" ("never" when zero).
func ago(t time.Time) string {
	if t.IsZero() {
		return "never"
	}
	d := time.Since(t).Round(time.Second)
	if d < time.Second {
		return "just now"
	}
	return fmt.Sprintf("%s ago", d)
}
