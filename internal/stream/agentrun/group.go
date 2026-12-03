package agentrun

import (
	"context"
	"sync"
	"time"
)

// group runs goroutines and joins them: every goroutine the console's host
// starts is in its group, and the host's end waits for all of them
// (bounded: a goroutine stuck in a write to a process that ignored its
// kill is reported, not waited for forever).
type group struct {
	mu   sync.Mutex
	n    int
	idle chan struct{} // closed while n is 0
}

// Go runs f in the group.
func (g *group) Go(f func()) {
	g.mu.Lock()
	if g.n == 0 {
		g.idle = make(chan struct{})
	}
	g.n++
	g.mu.Unlock()
	go func() {
		defer func() {
			g.mu.Lock()
			g.n--
			if g.n == 0 {
				close(g.idle)
			}
			g.mu.Unlock()
		}()
		f()
	}()
}

// running is how many of its goroutines still run.
func (g *group) running() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.n
}

// wait waits up to d for every goroutine to return; it returns how many
// still run.
func (g *group) wait(d time.Duration) int {
	t := time.NewTimer(d)
	defer t.Stop()
	for {
		g.mu.Lock()
		n, idle := g.n, g.idle
		g.mu.Unlock()
		if n == 0 {
			return 0
		}
		select {
		case <-idle: // one may have started since: look again
		case <-t.C:
			return g.running()
		}
	}
}

// fifo hands items from the host's loop to one goroutine in order,
// without ever blocking the loop: the goroutine may wait long (an ack, a
// write the agent doesn't read).
type fifo[T any] struct {
	mu    sync.Mutex
	items []T
	busy  bool          // the taker holds an item it has not finished
	wake  chan struct{} // a push for a waiting taker
	idle  chan struct{} // closed while empty and not busy, then replaced
}

func newFifo[T any]() *fifo[T] {
	idle := make(chan struct{})
	close(idle)
	return &fifo[T]{wake: make(chan struct{}, 1), idle: idle}
}

func (q *fifo[T]) push(v T) {
	q.mu.Lock()
	if len(q.items) == 0 && !q.busy {
		q.idle = make(chan struct{})
	}
	q.items = append(q.items, v)
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// take waits for the next item, which the taker finishes with done; false
// once ctx ends.
func (q *fifo[T]) take(ctx context.Context) (T, bool) {
	for {
		q.mu.Lock()
		if len(q.items) > 0 {
			v := q.items[0]
			q.items = q.items[1:]
			q.busy = true
			q.mu.Unlock()
			return v, true
		}
		q.mu.Unlock()
		select {
		case <-ctx.Done():
			var zero T
			return zero, false
		case <-q.wake:
		}
	}
}

// done says the item taken last is finished.
func (q *fifo[T]) done() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.busy = false
	if len(q.items) == 0 {
		close(q.idle)
	}
}

// drained waits up to d (or until ctx ends) for every item pushed to be
// finished; false if one is still waiting or being worked on.
func (q *fifo[T]) drained(ctx context.Context, d time.Duration) bool {
	q.mu.Lock()
	idle := q.idle
	q.mu.Unlock()
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-idle:
		return true
	case <-t.C:
	case <-ctx.Done():
	}
	return false
}
