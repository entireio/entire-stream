package console

import (
	"context"
	"sync"
)

// fifo hands items from the host's loop to one goroutine in order, without
// ever blocking the loop: the goroutine may wait long (a write the agent
// doesn't read).
type fifo[T any] struct {
	mu    sync.Mutex
	items []T
	wake  chan struct{} // a push for a waiting taker
}

func newFifo[T any]() *fifo[T] { return &fifo[T]{wake: make(chan struct{}, 1)} }

func (q *fifo[T]) push(v T) {
	q.mu.Lock()
	q.items = append(q.items, v)
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// take waits for the next item; false once ctx ends.
func (q *fifo[T]) take(ctx context.Context) (T, bool) {
	for {
		q.mu.Lock()
		if len(q.items) > 0 {
			v := q.items[0]
			q.items = q.items[1:]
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
