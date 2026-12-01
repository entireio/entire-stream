package agentrun

import (
	"encoding/json"
	"net"
	"slices"
	"sync"
)

// termConn is an attached terminal: writes go through its own goroutine,
// so a slow terminal never blocks the loop (it is dropped when its
// buffer fills).
type termConn struct {
	conn   net.Conn
	out    chan wireMsg
	mu     sync.Mutex
	closed bool
}

func (c *termConn) send(m wireMsg) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	select {
	case c.out <- m:
	default:
		c.closeLocked()
	}
}

func (c *termConn) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closeLocked()
}

// closeLocked ends the terminal: its writer sends what is queued, then
// closes the connection.
func (c *termConn) closeLocked() {
	if !c.closed {
		c.closed = true
		close(c.out)
	}
}

// attach serves a terminal on conn.
func (h *host) attach(conn net.Conn) {
	c := &termConn{conn: conn, out: make(chan wireMsg, 1024)}
	go func() {
		enc := json.NewEncoder(conn)
		for m := range c.out {
			if err := enc.Encode(m); err != nil {
				c.close()
			}
		}
		_ = conn.Close()
	}()
	go func() {
		dec := json.NewDecoder(conn)
		for {
			var m wireMsg
			if err := dec.Decode(&m); err != nil {
				h.post(evGone{c})
				return
			}
			h.post(evClient{c, m})
		}
	}()
	h.post(evAttach{c})
}

// welcome gives a terminal the session so far: history (with any pending
// permission), the commands and the status.
func (h *host) welcome(c *termConn) {
	h.terms[c] = true
	c.send(wireMsg{Type: msgHistory, Lines: slices.Clone(h.history)})
	c.send(wireMsg{Type: msgCommands, Commands: h.commands})
	c.send(wireMsg{Type: msgStatus, Status: h.status()})
	h.dirty()
}
