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
	report   func(string)
}

type queuedCall struct {
	id   uint64
	what string
	call func(context.Context) error
}

func newCallQueue(ctx context.Context, report func(string)) *callQueue {
	q := &callQueue{ctx: ctx, wake: make(chan struct{}, 1), report: report}
	go q.run(ctx)
	return q
}

func (q *callQueue) add(what string, call func(context.Context) error) {
	q.mu.Lock()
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
		for wait := 250 * time.Millisecond; ; wait = min(wait*2, 30*time.Second) {
			callCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
			err := c.call(callCtx)
			cancel()
			if err == nil || ctx.Err() != nil {
				break
			}
			re, refused := errors.AsType[*livestream.ReadError](err)
			if refused && re.Code == codeNoLiveSession {
				// The session opens with its first transcript line: retry
				// soon, so nothing said before is lost.
				wait = min(wait, notOpenRetry)
			} else if _, other := errors.AsType[*livestream.HostConnectedError](err); other || errors.Is(err, livestream.ErrInvalidEvent) ||
				(refused && re.StatusCode >= 400 && re.StatusCode < 500 && re.StatusCode != http.StatusRequestTimeout && re.StatusCode != http.StatusTooManyRequests) {
				q.report(fmt.Sprintf("console: %s refused: %v", c.what, err)) // retrying sends the same refusal
				break
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}
		}
		q.mu.Lock()
		q.calls = slices.DeleteFunc(q.calls, func(x queuedCall) bool { return x.id == c.id })
		q.inFlight = 0
		q.mu.Unlock()
	}
}

// drain waits up to d for the queue to empty (the session's last events),
// or for its context to end.
func (q *callQueue) drain(d time.Duration) {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) && q.ctx.Err() == nil {
		q.mu.Lock()
		n := len(q.calls)
		q.mu.Unlock()
		if n == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}
