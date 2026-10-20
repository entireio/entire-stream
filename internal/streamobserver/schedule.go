package streamobserver

import "time"

const (
	readDelay      = 250 * time.Millisecond
	settleWindow   = time.Second
	endQuietWindow = 750 * time.Millisecond
)

type readResult struct {
	advanced bool
	more     bool // bounded batch ended before all available data was consumed
	partial  bool // EOF in an incomplete record; wait for a later write if it stays partial
}

// wake coalesces bursts without pushing a pending read back indefinitely. A
// notification queued while a read runs is processed by the same event loop
// afterwards, scheduling another read rather than being lost behind a busy bit.
func (w *watched) wake(now time.Time) {
	if w.ended || w.fileless {
		return
	}
	due := now.Add(readDelay)
	if w.nextRead.IsZero() || due.Before(w.nextRead) {
		w.nextRead = due
	}
	w.retryUntil = now.Add(settleWindow)
}

func (w *watched) afterRead(now time.Time, result readResult) {
	w.nextRead = time.Time{}
	if w.ended {
		return
	}
	if result.advanced {
		w.retryUntil = now.Add(settleWindow)
	}
	switch {
	case result.more:
		// Backlog must drain without requiring another filesystem event.
		w.nextRead = now.Add(readDelay)
	case now.Before(w.retryUntil):
		w.nextRead = now.Add(readDelay)
		if w.retryUntil.Before(w.nextRead) {
			w.nextRead = w.retryUntil
		}
	case w.pendingEnd != "" && !result.partial && now.Before(w.endAfter):
		w.nextRead = w.endAfter
	}
	// Otherwise completely idle: no timer, stat, open or read until an event.
}

func nextReadTime(sessions map[string]*watched) time.Time {
	var next time.Time
	for _, w := range sessions {
		if !w.ended && !w.nextRead.IsZero() && (next.IsZero() || w.nextRead.Before(next)) {
			next = w.nextRead
		}
	}
	return next
}

func wakeSessions(sessions map[string]*watched, name string, all bool, now time.Time) {
	for _, w := range sessions {
		if all || w.name == name {
			w.wake(now)
		}
	}
}
