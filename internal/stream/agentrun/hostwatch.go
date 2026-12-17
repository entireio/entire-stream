package agentrun

import "time"

// hostPoll is how often Attach looks for its host (--host-pid).
const hostPoll = 500 * time.Millisecond

// endDeadline bounds the close after the host is gone: past it attach
// stops at once, the stream left open, so it never lingers long after its
// host. A variable for tests.
var endDeadline = 15 * time.Second

// watchHost's channel closes once process pid has exited (looked for every
// `every`). A host that has exited is all it says: a pid reused within one
// look is taken for the host still running.
func watchHost(pid int, every time.Duration) <-chan struct{} {
	gone := make(chan struct{})
	go func() {
		defer close(gone)
		for processRunning(pid) {
			time.Sleep(every)
		}
	}()
	return gone
}

// endBound stops the follow at once (cancel: the stream left open) if its
// close still runs endDeadline after the host is gone (ended).
func endBound(ended <-chan struct{}, cancel func()) {
	<-ended
	time.AfterFunc(endDeadline, cancel)
}
