package agentrun

import (
	"encoding/json"
	"net"
	"slices"
	"sync"
	"time"
)

// termFlush is how long a closing terminal's writer may take to send what
// is queued before its connection closes anyway; tests shorten it.
var termFlush = 5 * time.Second

// termConn is an attached terminal: writes go through its own goroutine,
// so a slow terminal never blocks the loop (it is dropped when its
// buffer fills).
type termConn struct {
	conn    net.Conn
	out     chan wireMsg
	flushed chan struct{} // closed when write returns: the queue went (or was given up)
	mu      sync.Mutex
	closed  bool
}

func newTermConn(conn net.Conn, queue int) *termConn {
	return &termConn{conn: conn, out: make(chan wireMsg, queue), flushed: make(chan struct{})}
}

func (c *termConn) send(m wireMsg) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	select {
	case c.out <- m:
	default: // dropped: nothing queued is worth waiting for
		c.closeLocked()
		_ = c.conn.Close() // unblocks its writer and reader
	}
}

func (c *termConn) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closeLocked()
}

// closeLocked ends the terminal: its writer sends what is queued, within
// termFlush (a terminal that stopped reading never holds it), then
// closes the connection.
func (c *termConn) closeLocked() {
	if !c.closed {
		c.closed = true
		close(c.out)
		if err := c.conn.SetWriteDeadline(time.Now().Add(termFlush)); err != nil {
			_ = c.conn.Close() // no deadline: the queue can't be waited for
		}
	}
}

// write sends the terminal's messages until it closes, then closes its
// connection.
func (c *termConn) write() {
	defer close(c.flushed)
	enc := json.NewEncoder(c.conn)
	for m := range c.out {
		if err := enc.Encode(m); err != nil {
			c.close()
		}
	}
	_ = c.conn.Close()
}

// attach serves a terminal on conn.
func (h *host) attach(conn net.Conn) {
	c := newTermConn(conn, 1024)
	go c.write()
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
	if h.beforeAttach != nil {
		h.beforeAttach()
	}
	// Under attachMu, which finish holds while it turns the waiting
	// terminals away: an attach is either in h.ev before finish drains it,
	// or sees the session ended.
	h.attachMu.Lock()
	defer h.attachMu.Unlock()
	if h.attachClosed {
		rejectEnded(c)
		return
	}
	select {
	case h.ev <- evAttach{c}: // the loop welcomes it, or finish turns it away
	case <-h.loopDone: // the loop ended with h.ev full: finish waits for attachMu
		rejectEnded(c)
	}
}

// rejectEnded tells terminal c, attaching once the session's loop ended,
// that the session ended.
func rejectEnded(c *termConn) {
	c.send(wireMsg{Type: msgEnded})
	c.close()
}

// welcome gives a terminal the session so far: history (with any pending
// permission), the commands and the status.
func (h *host) welcome(c *termConn) {
	h.terms[c] = true
	h.event("terminal.attached", map[string]string{keyMachine: h.cfg.Machine})
	h.terminalsChanged()
	c.send(wireMsg{Type: msgHistory, Lines: slices.Clone(h.history), Ref: h.cfg.Program + ":" + h.id,
		Machine: h.cfg.Machine, Path: h.cfg.Project.Repo})
	c.send(wireMsg{Type: msgCommands, Commands: h.commands})
	c.send(wireMsg{Type: msgStatus, Status: h.status()})
	h.dirty()
}

// detachTerminal removes terminal c (it detached, or its connection
// dropped); the session keeps running, unless the host ends with its only
// terminal (endWhenAlone: in the command's own process).
func (h *host) detachTerminal(c *termConn) {
	if !h.terms[c] {
		return
	}
	delete(h.terms, c)
	h.event("terminal.detached", map[string]string{keyMachine: h.cfg.Machine})
	h.terminalsChanged()
	if h.endWhenAlone && len(h.terms) == 0 {
		h.end()
	}
}

// terminalsChanged reports the terminal count: host/state and the
// registry entry.
func (h *host) terminalsChanged() {
	h.dirty()
	if h.onTerminals != nil {
		h.onTerminals(len(h.terms))
	}
}
