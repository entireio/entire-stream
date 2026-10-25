package main

import (
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

const (
	// sourceFormat names the fake's event format for livestream.
	sourceFormat = "live-session-fake/1"
	// reasonDetached is session.close's reason after an interrupt.
	reasonDetached = "detached"
)

// source plays a session's steps as a livestream.Source, each once it is
// due. Its events are fixed once written, so the stream can resend from any
// seq; detach is the one change, and it keeps every event already handed out.
type source struct {
	start time.Time
	now   func() time.Time
	ready chan struct{}

	mu    sync.Mutex
	steps []step
	next  int // index of the step Next returns next
	given int // steps Next has handed out at least once
	timer *time.Timer
}

func newSource(s *session, now func() time.Time) *source {
	return &source{start: s.start, now: now, ready: make(chan struct{}, 1), steps: s.steps}
}

// ResetTo implements livestream.Source.
func (src *source) ResetTo(seq int64) error {
	src.mu.Lock()
	defer src.mu.Unlock()
	if seq < 1 || seq > int64(len(src.steps))+1 {
		return fmt.Errorf("seq %d is outside the script's %d events", seq, len(src.steps))
	}
	src.next = int(seq - 1)
	return nil
}

// Next implements livestream.Source: the next step once it is due.
func (src *source) Next() (livestream.Event, bool, error) {
	src.mu.Lock()
	defer src.mu.Unlock()
	if src.next >= len(src.steps) {
		return livestream.Event{}, false, nil
	}
	st := src.steps[src.next]
	if wait := src.start.Add(st.at).Sub(src.now()); wait > 0 {
		src.wake(wait)
		return livestream.Event{}, false, nil
	}
	body, err := json.Marshal(st.body)
	if err != nil {
		return livestream.Event{}, false, fmt.Errorf("encode %s: %w", st.kind, err)
	}
	src.next++
	src.given = max(src.given, src.next)
	return livestream.Event{Kind: st.kind, Turn: st.turn, TS: st.ts, Body: body}, true, nil
}

// Ready implements livestream.Source.
func (src *source) Ready() <-chan struct{} { return src.ready }

// Format implements livestream.Source.
func (src *source) Format() string { return sourceFormat }

// wake signals Ready after d. The caller holds mu.
func (src *source) wake(d time.Duration) {
	if src.timer == nil {
		src.timer = time.AfterFunc(d, src.signal)
		return
	}
	src.timer.Reset(d)
}

func (src *source) signal() {
	select {
	case src.ready <- struct{}{}:
	default:
	}
}

// detach replaces the steps not yet handed out with a session.close
// "detached", due now. It returns the session's close reason: "" for a
// session that never opened (nothing is sent), "ended" for one whose close was
// already handed out.
func (src *source) detach() string {
	src.mu.Lock()
	defer src.mu.Unlock()
	if src.timer != nil {
		src.timer.Stop()
	}
	if src.given == 0 {
		src.steps = nil
		src.next = 0
		return ""
	}
	if last := src.steps[src.given-1]; last.kind == kindClose {
		if reason, ok := last.body["reason"].(string); ok {
			return reason
		}
		return "ended"
	}
	now := src.now()
	src.steps = append(src.steps[:src.given:src.given], step{
		at: now.Sub(src.start), kind: kindClose, ts: now, body: map[string]any{"reason": reasonDetached},
	})
	src.signal()
	return reasonDetached
}
