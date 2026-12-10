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
// state. It never blocks the host's loop: add, addEvent and replaceState
// only queue.
//
// During a long outage the queue is bounded by kind: the state is one call
// at most (replaceState), register and the permission calls are never
// dropped (answering depends on them; they are not bounded, but grow only
// with the requests asked, at a person's pace), and the control events
// keep the newest maxQueuedEvents: past that the oldest waiting event is
// dropped and counted, and once a call goes through again dropped is told
// how many, once.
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
	// dropped gets the number of events dropped since the last call that
	// went through, after the next call returns nil (from the queue's
	// goroutine). The queue is strictly ordered, so that call is the one
	// that waited longest: entire-api takes the host's calls again, and
	// the events kept go out right after it.
	dropped func(n int)

	mu       sync.Mutex
	calls    []queuedCall
	next     uint64 // the next call's id
	inFlight uint64 // the id of the call being sent, 0 when none
	nDropped int    // events dropped since a call last went through
	stopped  bool
	wake     chan struct{}
	idle     chan struct{} // closed while no call waits, then replaced
}

type queuedCall struct {
	id    uint64
	what  string
	call  func(context.Context) error
	event bool // a control event: dropped first in a long outage
}

// maxQueuedEvents bounds the control events waiting (the one in flight
// aside). A session makes a few per turn (turn.start, turn.end) and per
// terminal attached or detached, so 1,000 hold hours of a busy session
// offline, in some 100 KB; past that the page's history of the outage is
// already partial and the newest events matter most (the state, sent
// apart, says where the session is). Dropping the oldest keeps the rest in
// order and the newest context. It can leave a turn.end or
// terminal.detached without its start: entire-api takes each event on its
// own (its model here, streamtest's consolemodel.go, pairs nothing: a
// turn.end is keyed by its turn id, the first wins), and the state, not
// the events, says whether a turn runs and how many terminals attach.
const maxQueuedEvents = 1000

func newCallQueue(c clock, delay func(int, time.Duration) time.Duration, retry func(error) bool,
	after func(error) time.Duration, refused func(string, error), dropped func(int)) *callQueue {
	idle := make(chan struct{})
	close(idle)
	return &callQueue{clock: c, delay: delay, retry: retry, after: after, refused: refused, dropped: dropped,
		wake: make(chan struct{}, 1), idle: idle}
}

// add queues call, named what; it is never dropped but by stop.
func (q *callQueue) add(what string, call func(context.Context) error) {
	q.push(queuedCall{what: what, call: call})
}

// addEvent queues call, a control event named what: past maxQueuedEvents
// waiting, the oldest waiting is dropped and counted.
func (q *callQueue) addEvent(what string, call func(context.Context) error) {
	q.push(queuedCall{what: what, call: call, event: true})
}

func (q *callQueue) push(c queuedCall) {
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
	if c.event {
		q.dropOldestEvent()
	}
	q.next++
	c.id = q.next
	q.calls = append(q.calls, c)
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// dropOldestEvent drops the oldest waiting event when maxQueuedEvents
// wait, making room for one more. Called with mu held.
func (q *callQueue) dropOldestEvent() {
	waiting, oldest := 0, -1
	for i, c := range q.calls {
		if c.event && c.id != q.inFlight {
			waiting++
			if oldest < 0 {
				oldest = i
			}
		}
	}
	if waiting >= maxQueuedEvents {
		q.calls = slices.Delete(q.calls, oldest, oldest+1)
		q.nDropped++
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

// run sends the calls until ctx ends: once it has, no call waiting starts.
func (q *callQueue) run(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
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
		sent := false // entire-api took it: it is reachable again
		for n := 1; ; n++ {
			err := c.call(ctx)
			if err == nil || ctx.Err() != nil {
				sent = err == nil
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
		if sent {
			q.mu.Lock()
			dropped := q.nDropped
			q.nDropped = 0
			q.mu.Unlock()
			if dropped > 0 && q.dropped != nil {
				q.dropped(dropped) // unlocked (it may wait for the host's loop), before the call leaves: drain sees it said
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
