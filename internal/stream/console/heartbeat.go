package console

import (
	"context"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// The presence timing: a heartbeat every heartbeatEvery, and the server
// marks a host offline after offlineAfter without a post (entire-api's).
// A host that couldn't reach entire-api for offlineAfter says so.
const (
	heartbeatEvery = 15 * time.Second
	offlineAfter   = 45 * time.Second
)

// heartbeat posts host/heartbeat (presence only: the host's id, no state)
// every heartbeatEvery on its own goroutine, outside the ordered call
// queue, so a slow state or event post never makes the host look offline.
type heartbeat struct {
	clock clock
	beat  func(ctx context.Context) error
	// offline tells the host it couldn't reach entire-api for offlineAfter
	// (true) or reached it again (false).
	offline func(down bool)
	// revived tells the host a beat got through after offlineAfter or more
	// of wall time without one (the machine slept, say) while it never
	// counted as down: entire-api may have settled the host offline (its
	// turn ended, its phase idle) and revived it silently. Optional.
	revived func()
	// refused gets a refusal for good (host_superseded, the session gone,
	// access revoked); the heartbeat stops.
	refused func(err error)
}

// run beats until ctx ends or a beat is refused for good. The first beat
// comes heartbeatEvery after the start: registering was the last sign of
// life. A beat that waits for the login (livestream's 401 handling) just
// waits: presence stops, which is what the page should show.
func (b *heartbeat) run(ctx context.Context) {
	var failing time.Time // since when beats fail; zero while they work
	down := false
	// last is the wall time of the last sign of life that got through
	// (Round(0) drops the monotonic reading, which stops while the
	// machine sleeps).
	last := b.clock.Now().Round(0)
	for {
		select {
		case <-ctx.Done():
			return
		case <-b.clock.After(heartbeatEvery):
		}
		err := b.beat(ctx)
		switch {
		case ctx.Err() != nil:
			return
		case err == nil:
			now := b.clock.Now().Round(0)
			failing = time.Time{}
			switch {
			case down:
				down = false
				b.offline(false)
			case now.Sub(last) >= offlineAfter && b.revived != nil:
				b.revived()
			}
			last = now
		case livestream.Retryable(err):
			now := b.clock.Now()
			if failing.IsZero() {
				failing = now
			}
			if !down && now.Sub(failing) >= offlineAfter-heartbeatEvery {
				down = true // the last beat that went out was offlineAfter ago
				b.offline(true)
			}
		default:
			b.refused(err)
			return
		}
	}
}
