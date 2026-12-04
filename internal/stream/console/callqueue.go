package console

import (
	"context"
	"slices"
	"sync"
	"time"
)

// callQueue sends the host's calls to entire-api in order (register, then
// state, events and permissions as they happen), each retried until it
// succeeds or is refused for good; replaceState keeps only the latest
// state. It never blocks the host's loop: add and replaceState only queue.
type callQueue struct {
	clock clock
	// delay is the wait before retry n of a call (its Retry-After, or 0):
	// the stream's own policy (livestream's RetryDelay).
	delay func(n int, after time.Duration) time.Duration
	// retry reports whether a failure may go away by itself.
	retry func(err error) bool
	// after is a failure's Retry-After, 0 without one.
	after func(err error) time.Duration
	// refused gets a call refused for good (from the queue's goroutine).
	refused func(what string, err error)

	mu       sync.Mutex
	calls    []queuedCall
	next     uint64 // the next call's id
	inFlight uint64 // the id of the call being sent, 0 when none
	stopped  bool
	wake     chan struct{}
	idle     chan struct{} // closed while no call waits, then replaced
}

type queuedCall struct {
	id   uint64
	what string
	call func(context.Context) error
}

func newCallQueue(c clock, delay func(int, time.Duration) time.Duration, retry func(error) bool,
	after func(error) time.Duration, refused func(string, error)) *callQueue {
	idle := make(chan struct{})
	close(idle)
	return &callQueue{clock: c, delay: delay, retry: retry, after: after, refused: refused, wake: make(chan struct{}, 1), idle: idle}
}

// add queues call, named what.
func (q *callQueue) add(what string, call func(context.Context) error) {
	q.mu.Lock()
	if q.stopped {
		q.mu.Unlock()
		return
	}
	select {
	case <-q.idle: // it was empty: it waits again
		q.idle = make(chan struct{})
	default:
	}
	q.next++
	q.calls = append(q.calls, queuedCall{q.next, what, call})
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// callState names the state's calls, of which only the latest waits.
const callState = "state"

// replaceState queues call, the host's state, in place of the state
// waiting: only the latest goes out. The one in flight still goes out
// first.
func (q *callQueue) replaceState(call func(context.Context) error) {
	q.mu.Lock()
	q.calls = slices.DeleteFunc(q.calls, func(c queuedCall) bool { return c.what == callState && c.id != q.inFlight })
	q.mu.Unlock()
	q.add(callState, call)
}

// stop drops the waiting calls and takes no more: the host stopped
// reporting (another host has the session). The one in flight finishes.
func (q *callQueue) stop() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopped = true
	q.calls = slices.DeleteFunc(q.calls, func(c queuedCall) bool { return c.id != q.inFlight })
	if len(q.calls) == 0 {
		q.closeIdle()
	}
}

func (q *callQueue) closeIdle() {
	select {
	case <-q.idle:
	default:
		close(q.idle)
	}
}

// run sends the calls until ctx ends.
func (q *callQueue) run(ctx context.Context) {
	for {
		q.mu.Lock()
		if len(q.calls) == 0 {
			q.mu.Unlock()
			select {
			case <-ctx.Done():
				return
			case <-q.wake:
				continue
			}
		}
		c := q.calls[0]
		q.inFlight = c.id
		q.mu.Unlock()
		for n := 1; ; n++ {
			err := c.call(ctx)
			if err == nil || ctx.Err() != nil {
				break
			}
			if !q.retry(err) {
				q.refused(c.what, err)
				break
			}
			select {
			case <-ctx.Done():
				return
			case <-q.clock.After(q.delay(n, q.after(err))):
			}
		}
		q.mu.Lock()
		q.calls = slices.DeleteFunc(q.calls, func(x queuedCall) bool { return x.id == c.id })
		q.inFlight = 0
		if len(q.calls) == 0 {
			q.closeIdle()
		}
		q.mu.Unlock()
	}
}

// drain waits up to d (on the queue's clock) for the queue to empty: the
// session's last state and events. False if calls were left.
func (q *callQueue) drain(d time.Duration) bool {
	q.mu.Lock()
	idle := q.idle
	q.mu.Unlock()
	select {
	case <-idle:
		return true
	case <-q.clock.After(d):
		return false
	}
}
