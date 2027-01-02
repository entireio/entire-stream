package console

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

var (
	errRetry = errors.New("the network")
	errFinal = errors.New("refused")
)

// queueRig is a call queue on a fake clock whose delay is n seconds plus
// the Retry-After, recording what it sent, the delays asked and the
// refusals.
type queueRig struct {
	q     *callQueue
	clock *fakeClock
	mu    sync.Mutex
	sent  []string
	waits []string
	final []string
	drops []int
	ctx   context.Context
}

func newQueueRig(t *testing.T) *queueRig {
	t.Helper()
	r := &queueRig{clock: newFakeClock()}
	r.q = newCallQueue(r.clock,
		func(n int, after time.Duration) time.Duration {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.waits = append(r.waits, fmt.Sprintf("%d+%s", n, after))
			return time.Duration(n)*time.Second + after
		},
		func(err error) bool { return errors.Is(err, errRetry) },
		func(err error) time.Duration {
			if errors.Is(err, errRetry) {
				return 2 * time.Second
			}
			return 0
		},
		func(what string, err error) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.final = append(r.final, what+": "+err.Error())
		},
		func(n int) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.drops = append(r.drops, n)
		})
	ctx, cancel := context.WithCancel(t.Context())
	r.ctx = ctx
	done := make(chan struct{})
	go func() { r.q.run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return r
}

// call is a call that records what and returns the errors given, in turn,
// then nil.
func (r *queueRig) call(what string, errs ...error) func(context.Context) error {
	return func(context.Context) error {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.sent = append(r.sent, what)
		if len(errs) == 0 {
			return nil
		}
		err := errs[0]
		errs = errs[1:]
		return err
	}
}

func (r *queueRig) got() (sent, waits, final string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return fmt.Sprint(r.sent), fmt.Sprint(r.waits), fmt.Sprint(r.final)
}

// Calls go out in order; a failure that may pass is retried after the
// stream's delay (with its Retry-After), on the clock; a refusal is handed
// over and the queue goes on.
func TestCallQueueOrderRetryAndRefusal(t *testing.T) {
	t.Parallel()
	r := newQueueRig(t)
	r.q.add("register", r.call("register", errRetry, errRetry))
	r.q.add("state", r.call("state", errFinal))
	r.q.add("events", r.call("events"))
	r.clock.WaitForWaiters(t, 1)
	r.clock.Advance(3 * time.Second) // 1 s + Retry-After 2 s
	r.clock.WaitForWaiters(t, 1)
	r.clock.Advance(4 * time.Second)
	if !r.q.drain(time.Minute) {
		t.Fatal("not drained")
	}
	sent, waits, final := r.got()
	if sent != "[register register register state events]" || waits != "[1+2s 2+2s]" || final != "[state: refused]" {
		t.Fatalf("sent %s, waits %s, refused %s", sent, waits, final)
	}
}

// replaceState keeps only the latest waiting state; the one in flight
// still goes out first.
func TestCallQueueReplaceKeepsTheLatest(t *testing.T) {
	t.Parallel()
	r := newQueueRig(t)
	inFlight, release := make(chan struct{}), make(chan struct{})
	r.q.replaceState(func(context.Context) error {
		close(inFlight)
		<-release
		return r.call("state 1")(nil)
	})
	<-inFlight
	r.q.replaceState(r.call("state 2"))
	r.q.add("events", r.call("events"))
	r.q.replaceState(r.call("state 3"))
	close(release)
	if !r.q.drain(time.Minute) {
		t.Fatal("not drained")
	}
	if sent, _, _ := r.got(); sent != "[state 1 events state 3]" {
		t.Fatalf("sent %s", sent)
	}
}

// stop drops what waits and takes nothing more.
func TestCallQueueStop(t *testing.T) {
	t.Parallel()
	r := newQueueRig(t)
	inFlight, release := make(chan struct{}), make(chan struct{})
	r.q.add("register", func(context.Context) error { close(inFlight); <-release; return nil })
	<-inFlight
	r.q.add("state", r.call("state"))
	r.q.stop()
	r.q.add("events", r.call("events"))
	close(release)
	if !r.q.drain(time.Minute) {
		t.Fatal("not drained")
	}
	if sent, _, _ := r.got(); sent != "[]" {
		t.Fatalf("sent after stop: %s", sent)
	}
}

// drain is bounded on the clock: a call that hangs leaves it false.
func TestCallQueueDrainIsBounded(t *testing.T) {
	t.Parallel()
	r := newQueueRig(t)
	r.q.add("state", func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })
	drained := make(chan bool)
	go func() { drained <- r.q.drain(5 * time.Second) }()
	r.clock.WaitForWaiters(t, 1)
	r.clock.Advance(5 * time.Second)
	if <-drained {
		t.Fatal("drained with a call hanging")
	}
}

// In a long outage the waiting events are bounded: past maxQueuedEvents
// the oldest waiting is dropped (the one in flight is not), register,
// permissions and the latest state are kept, the rest goes out in order
// once entire-api is back, and the drop is told once, with its count.
func TestCallQueueBoundsEventsInAnOutage(t *testing.T) {
	t.Parallel()
	r := newQueueRig(t)
	r.q.addEvent("e0", r.call("e0", errRetry)) // in flight, failing: the outage
	r.clock.WaitForWaiters(t, 1)
	r.q.add("register", r.call("register"))
	const over = 5
	for i := 1; i <= maxQueuedEvents+over; i++ {
		if i == 3 {
			r.q.add("permission r1", r.call("permission r1"))
			r.q.replaceState(r.call("state"))
		}
		what := fmt.Sprintf("e%d", i)
		r.q.addEvent(what, r.call(what))
	}
	r.clock.Advance(3 * time.Second)
	if !r.q.drain(time.Minute) {
		t.Fatal("not drained")
	}
	r.q.addEvent("after", r.call("after")) // nothing more dropped: nothing more said
	if !r.q.drain(time.Minute) {
		t.Fatal("not drained")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	want := []string{"e0", "e0", "register", "permission r1", "state"}
	for i := over + 1; i <= maxQueuedEvents+over; i++ {
		want = append(want, fmt.Sprintf("e%d", i))
	}
	want = append(want, "after")
	if fmt.Sprint(r.sent) != fmt.Sprint(want) {
		t.Fatalf("sent %d calls, starting %v", len(r.sent), r.sent[:min(len(r.sent), 8)])
	}
	if fmt.Sprint(r.drops) != fmt.Sprint([]int{over}) {
		t.Fatalf("told drops %v, want [%d] once", r.drops, over)
	}
}

func TestRequiredCallsCannotGrowWithoutBound(t *testing.T) {
	t.Parallel()
	q := newCallQueue(wallClock{}, nil, nil, nil, nil, nil)
	failures := 0
	q.overflow = func() { failures++ }
	for range maxQueuedCalls + 10 {
		q.add("permission", func(context.Context) error { return nil })
	}
	if failures != 1 || len(q.calls) != maxQueuedCalls || !q.stopped {
		t.Fatalf("overflow reports %d, retained %d, stopped %v", failures, len(q.calls), q.stopped)
	}
}
