package acpdebug

import (
	"crypto/rand"
	"encoding/hex"
	"sync"
	"sync/atomic"
)

const (
	// defaultStreamBuffer is how many outbound messages a stream holds while
	// no GET is attached. Replies are tiny and the debug server only emits
	// stub replies, so overflow means a client never opened its stream; we
	// drop and log instead of blocking the POST handler.
	defaultStreamBuffer = 256
	// defaultStreamBytes caps the bytes a stream may hold queued, since
	// forwarded updates can be large.
	defaultStreamBytes = 64 << 20
)

// connectionStream is the key of the connection-scoped stream; session-scoped
// streams are keyed by their session ID.
const connectionStream = ""

// stream is one SSE channel (connection-scoped or session-scoped). Messages
// pushed before a GET attaches are queued and delivered once it does.
type stream struct {
	queue    chan []byte
	bytes    atomic.Int64 // bytes currently queued
	maxBytes int64

	mu       sync.Mutex
	detach   chan struct{} // closed to kick the currently attached reader
	attached bool
	opened   bool // a reader has attached at least once
}

// attach registers a new reader and returns a channel that is closed when a
// newer reader replaces it. A later GET for the same stream wins, which is
// what a reconnecting client expects.
func (s *stream) attach() (kicked <-chan struct{}, replaced bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.attached {
		close(s.detach)
		replaced = true
	}
	s.detach = make(chan struct{})
	s.attached = true
	s.opened = true
	return s.detach, replaced
}

// release marks the reader gone if it is still the current one.
func (s *stream) release(kicked <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.detach == kicked {
		s.attached = false
	}
}

// taken accounts for a message the reader dequeued.
func (s *stream) taken(msg []byte) { s.bytes.Add(-int64(len(msg))) }

type connection struct {
	id      string
	streams map[string]*stream
	closed  chan struct{}
}

// registry tracks connections and their streams. It is the only shared state
// in the server.
type registry struct {
	mu       sync.Mutex
	conns    map[string]*connection
	closed   bool  // set by closeAll; no live connections are created after
	buf      int   // messages a stream queues
	maxBytes int64 // bytes a stream queues
}

func newRegistry(buf int) *registry {
	return &registry{conns: map[string]*connection{}, buf: buf, maxBytes: defaultStreamBytes}
}

// newConn builds a connection; after closeAll it is born closed and not
// stored, so its readers return at once and nothing leaks.
func newConn(id string) *connection {
	return &connection{id: id, streams: map[string]*stream{}, closed: make(chan struct{})}
}

func newID(prefix string) string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return prefix + "_" + hex.EncodeToString(b)
}

func (r *registry) create() *connection {
	c := newConn(newID("conn"))
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		close(c.closed)
		return c
	}
	r.conns[c.id] = c
	return c
}

// get returns the connection, creating it if unknown. The debug server never
// rejects: a client that skipped initialize still gets its messages logged.
func (r *registry) get(id string) (c *connection, known bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if c, ok := r.conns[id]; ok {
		return c, true
	}
	c = newConn(id)
	if r.closed {
		close(c.closed)
		return c, false
	}
	r.conns[id] = c
	return c, false
}

// lookup returns a connection without creating it.
func (r *registry) lookup(id string) (*connection, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	c, ok := r.conns[id]
	return c, ok
}

// opened reports whether the client ever opened this stream, without
// creating it.
func (r *registry) opened(c *connection, key string) bool {
	r.mu.Lock()
	s, ok := c.streams[key]
	r.mu.Unlock()
	if !ok {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.opened
}

func (r *registry) stream(c *connection, key string) *stream {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := c.streams[key]
	if !ok {
		s = &stream{queue: make(chan []byte, r.buf), maxBytes: r.maxBytes}
		c.streams[key] = s
	}
	return s
}

// push queues msg on the stream without blocking. It reports false if the
// message-count or byte budget is exhausted.
func (r *registry) push(c *connection, key string, msg []byte) bool {
	s := r.stream(c, key)
	if s.bytes.Add(int64(len(msg))) > s.maxBytes {
		s.bytes.Add(-int64(len(msg)))
		return false
	}
	select {
	case s.queue <- msg:
		return true
	default:
		s.bytes.Add(-int64(len(msg)))
		return false
	}
}

// remove deletes the connection and ends its open streams.
func (r *registry) remove(id string) bool {
	r.mu.Lock()
	c, ok := r.conns[id]
	delete(r.conns, id)
	r.mu.Unlock()
	if ok {
		close(c.closed)
	}
	return ok
}

// closeAll ends every open stream; used on shutdown so SSE handlers return.
func (r *registry) closeAll() {
	r.mu.Lock()
	r.closed = true
	conns := r.conns
	r.conns = map[string]*connection{}
	r.mu.Unlock()
	for _, c := range conns {
		close(c.closed)
	}
}
