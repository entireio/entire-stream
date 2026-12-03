package agentrun

import (
	"context"
	"time"
)

// The host's one retry policy, for every call, reconnect and check it
// repeats: a wait that starts at retryFirst and doubles up to retryMax.
// Tests shorten them.
var (
	retryFirst = 250 * time.Millisecond
	retryMax   = 30 * time.Second
)

// backoff is one retry loop's wait; its zero value starts at retryFirst.
type backoff struct {
	last    time.Duration
	observe func(time.Duration) // each wait as it starts (tests)
}

// wait sleeps the next wait; false once ctx ended.
func (b *backoff) wait(ctx context.Context) bool {
	b.last = min(max(b.last*2, retryFirst), retryMax)
	if b.observe != nil {
		b.observe(b.last)
	}
	t := time.NewTimer(b.last)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// reset starts the waits over (the thing retried worked for a while).
func (b *backoff) reset() { b.last = 0 }
