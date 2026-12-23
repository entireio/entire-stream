package agentrun

import (
	"context"
	"time"
)

// hostPoll is how often Attach looks for its host (--host-pid).
const hostPoll = 500 * time.Millisecond

// endDeadline bounds the close after the host is gone: past it attach
// stops at once, the stream left open, so it never lingers long after its
// host. A variable for tests.
var endDeadline = 15 * time.Second

// watchHost's channel closes once process pid has exited (looked for every
// `every`), until ctx ends. A host that has exited is all it says: a pid
// reused within one look is taken for the host still running.
func watchHost(ctx context.Context, pid int, every time.Duration) <-chan struct{} {
	gone := make(chan struct{})
	go func() {
		tick := time.NewTicker(every)
		defer tick.Stop()
		for processRunning(pid) {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
		close(gone)
	}()
	return gone
}

// endBound stops the follow at once (cancel: the stream left open) if its
// close still runs endDeadline after the host is gone (ended), until ctx
// ends.
func endBound(ctx context.Context, ended <-chan struct{}, cancel func()) {
	select {
	case <-ctx.Done():
	case <-ended:
		time.AfterFunc(endDeadline, cancel)
	}
}
