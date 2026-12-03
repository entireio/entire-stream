package agentrun

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// callQueue sends the host's calls to entire-api in order, each retried
// until it succeeds or is refused for good; replace keeps only the
// latest of a kind (the state).
type callQueue struct {
	ctx      context.Context
	mu       sync.Mutex
	calls    []queuedCall
	next     uint64 // the next call's id
	inFlight uint64 // the id of the call being sent, 0 when none
	wake     chan struct{}
	idle     chan struct{} // closed while no call waits, then replaced
	report   func(string)
}

type queuedCall struct {
	id   uint64
	what string
	call func(context.Context) error
}

// newCallQueue starts the queue's sender in g; it returns once ctx ends.
func newCallQueue(ctx context.Context, g *group, report func(string)) *callQueue {
	idle := make(chan struct{})
	close(idle)
	q := &callQueue{ctx: ctx, wake: make(chan struct{}, 1), idle: idle, report: report}
	g.Go(func() { q.run(ctx) })
	return q
}

func (q *callQueue) add(what string, call func(context.Context) error) {
	q.mu.Lock()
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

// replace queues call in place of the queued calls of what (one
// session's state: "state:<id>"); the one in flight still goes out, then
// call.
func (q *callQueue) replace(what string, call func(context.Context) error) {
	q.mu.Lock()
	q.calls = slices.DeleteFunc(q.calls, func(c queuedCall) bool { return c.what == what && c.id != q.inFlight })
	q.mu.Unlock()
	q.add(what, call)
}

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
		var retry backoff
		for {
			callCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
			err := c.call(callCtx)
			cancel()
			if err == nil || ctx.Err() != nil {
				break
			}
			if refusedCall(err) {
				q.report(fmt.Sprintf("console: %s refused: %v", c.what, err)) // retrying sends the same refusal
				break
			}
			if !retry.wait(ctx) {
				return
			}
		}
		q.mu.Lock()
		q.calls = slices.DeleteFunc(q.calls, func(x queuedCall) bool { return x.id == c.id })
		q.inFlight = 0
		if len(q.calls) == 0 {
			close(q.idle)
		}
		q.mu.Unlock()
	}
}

// drain waits up to d for the queue to empty (the session's last events),
// or for its context to end; false if calls were left.
func (q *callQueue) drain(d time.Duration) bool {
	q.mu.Lock()
	idle := q.idle
	q.mu.Unlock()
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-idle:
		return true
	case <-t.C:
	case <-q.ctx.Done():
	}
	return false
}

// refusedCall is a call's refusal that retrying won't change: another
// host, an invalid event, a 4xx (not a 408, a 429 or a session not open
// yet).
func refusedCall(err error) bool {
	if _, other := errors.AsType[*livestream.HostConnectedError](err); other || errors.Is(err, livestream.ErrInvalidEvent) {
		return true
	}
	re, refused := errors.AsType[*livestream.ReadError](err)
	return refused && re.Code != codeNoLiveSession && re.StatusCode >= 400 && re.StatusCode < 500 &&
		re.StatusCode != http.StatusRequestTimeout && re.StatusCode != http.StatusTooManyRequests
}
