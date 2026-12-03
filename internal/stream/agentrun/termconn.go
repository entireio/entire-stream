package agentrun

import (
	"encoding/json"
	"net"
	"sync"
	"time"
)

// termFlush is how long the session's end waits for the terminals'
// writers to send what is left before their connections close anyway.
const termFlush = 5 * time.Second

// termConn is an attached terminal: a reader of the host's message list
// with its own writer, so a slow terminal never blocks the loop and is
// never dropped for being slow; it catches up from its bookmark, or from
// the state when it fell behind the kept entries.
type termConn struct {
	conn    net.Conn
	done    chan struct{} // closed when the terminal goes
	once    sync.Once
	flushed chan struct{} // closed when its writer returned
}

// close drops the terminal at once: its writer stops, its connection
// closes.
func (c *termConn) close() {
	c.once.Do(func() {
		close(c.done)
		_ = c.conn.Close()
	})
}

// write sends the list's entries from the terminal's bookmark on, until
// the list closes (all sent) or the terminal goes.
func (c *termConn) write(l *msgList) {
	defer close(c.flushed)
	defer c.close()
	enc := json.NewEncoder(c.conn)
	var mark int64
	for {
		out, next, ok := l.read(mark, c.done)
		if !ok {
			return
		}
		for _, m := range out {
			if err := enc.Encode(m); err != nil {
				return // the terminal went
			}
		}
		mark = next
	}
}

// attach serves a terminal on conn.
func (h *host) attach(conn net.Conn) {
	c := &termConn{conn: conn, done: make(chan struct{}), flushed: make(chan struct{})}
	h.g.Go(func() { c.write(h.msgs) })
	h.g.Go(func() {
		dec := json.NewDecoder(conn)
		for {
			var m wireMsg
			if err := dec.Decode(&m); err != nil {
				h.post(evGone{c})
				return
			}
			h.post(evClient{c, m})
		}
	})
	h.post(evAttach{c})
}

// welcome counts a terminal in; its writer gives it the state and the
// session so far.
func (h *host) welcome(c *termConn) {
	h.terms[c] = true
	h.dirty()
}

// closeTerminals ends every terminal once the list closed: each writer
// sends what is left, within termFlush, then its connection closes.
func (h *host) closeTerminals() {
	h.msgs.close()
	deadline := time.Now().Add(termFlush)
	for c := range h.terms {
		t := time.NewTimer(time.Until(deadline))
		select {
		case <-c.flushed:
		case <-t.C:
		}
		t.Stop()
		c.close()
	}
}
