package acpdebug

import (
	"crypto/rand"
	"encoding/hex"
	"sync"
	"sync/atomic"
	"time"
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
// pushed before a GET attaches are queued and delivered once it does. Queue
// items are already SSE-framed and may hold several events (a session/load
// replay is one item), so the reader writes them as they are.
type stream struct {
	queue    chan []byte
	bytes    atomic.Int64 // framed bytes currently queued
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

	lastSeen atomic.Int64 // unix nanos of the last request naming this connection

	// issued: this server handed out the id (initialize, a live view). An
	// id it only adopted from a POST (a client from before a restart) is
	// not, so that client's stream request still gets 404 and it
	// initializes again.
	issued bool

	// relay is set at initialize when the client advertised
	// clientCapabilities._meta.entire.relay: it runs session/prompt requests
	// relayed from other participants, and its session/request_permission
	// requests are offered to them instead of answered by the stub.
	relay atomic.Bool
	// liveView is set on a browser live view's connection (handleLive):
	// only those get task frames, never ACP clients.
	liveView atomic.Bool
}

func (c *connection) touch() { c.lastSeen.Store(time.Now().UnixNano()) }

// idleFor reports how long since the connection last saw a request.
func (c *connection) idleFor() time.Duration {
	return time.Since(time.Unix(0, c.lastSeen.Load()))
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
	c := &connection{id: id, streams: map[string]*stream{}, closed: make(chan struct{})}
	c.touch()
	return c
}

func newID(prefix string) string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return prefix + "_" + hex.EncodeToString(b)
}

func (r *registry) create() *connection {
	c := newConn(newID("conn"))
	c.issued = true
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
		c.touch()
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

// reading reports whether a reader is attached to the stream right now.
func (r *registry) reading(c *connection, key string) bool {
	r.mu.Lock()
	s, ok := c.streams[key]
	r.mu.Unlock()
	if !ok {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attached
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
	return r.pushAll(c, key, [][]byte{msg})
}

// pushAll queues msgs as one item, so a long session/load replay takes one
// slot of the message-count budget instead of overflowing it. The item is
// delivered whole or not at all.
func (r *registry) pushAll(c *connection, key string, msgs [][]byte) bool {
	var item []byte
	for _, m := range msgs {
		item = append(item, sseData(m)...)
	}
	s := r.stream(c, key)
	if s.bytes.Add(int64(len(item))) > s.maxBytes {
		s.bytes.Add(-int64(len(item)))
		return false
	}
	select {
	case s.queue <- item:
		return true
	default:
		s.bytes.Add(-int64(len(item)))
		return false
	}
}

// pushFrame queues an already-framed SSE item (e.g. "event: task\n…"),
// sharing push's message-count and byte budgets.
func (r *registry) pushFrame(c *connection, key string, frame []byte) bool {
	s := r.stream(c, key)
	if s.bytes.Add(int64(len(frame))) > s.maxBytes {
		s.bytes.Add(-int64(len(frame)))
		return false
	}
	select {
	case s.queue <- frame:
		return true
	default:
		s.bytes.Add(-int64(len(frame)))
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

// removeIfIdle removes c unless it was already removed or any of its streams
// has a reader attached. It reports whether it removed c.
func (r *registry) removeIfIdle(c *connection) bool {
	r.mu.Lock()
	if r.conns[c.id] != c {
		r.mu.Unlock()
		return false
	}
	for _, st := range c.streams {
		st.mu.Lock()
		attached := st.attached
		st.mu.Unlock()
		if attached {
			r.mu.Unlock()
			return false
		}
	}
	delete(r.conns, c.id)
	r.mu.Unlock()
	close(c.closed)
	return true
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
