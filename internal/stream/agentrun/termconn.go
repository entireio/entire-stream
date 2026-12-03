package agentrun

import (
	"encoding/json"
	"net"
	"sync"
	"time"
)

// termFlush is how long the session's end waits for the terminals'
// writers to send what is left, and a terminal's last message may take,
// before its connection closes anyway; tests shorten it.
var termFlush = 5 * time.Second

// termConn is an attached terminal: a reader of the host's message list
// with a writer of its own, so a slow terminal never blocks the loop and
// is never dropped for being slow: it catches up from its bookmark, or
// from the state when it fell behind the kept entries. Several may attach
// at once.
type termConn struct {
	conn    net.Conn
	about   wireMsg       // the session's reference, machine and checkout, for its state
	done    chan struct{} // closed when the terminal goes
	once    sync.Once
	mu      sync.Mutex
	last    *wireMsg      // sent once its reads end (detached, ended): under mu
	flushed chan struct{} // closed when its writer returned
}

func newTermConn(conn net.Conn, about wireMsg) *termConn {
	return &termConn{conn: conn, about: about, done: make(chan struct{}), flushed: make(chan struct{})}
}

// end stops the terminal's reads; its writer sends m (when set), within
// termFlush, then closes the connection.
func (c *termConn) end(m *wireMsg) {
	c.once.Do(func() {
		c.mu.Lock()
		c.last = m
		c.mu.Unlock()
		if err := c.conn.SetWriteDeadline(time.Now().Add(termFlush)); err != nil {
			_ = c.conn.Close() // no deadline: nothing can be waited for
		}
		close(c.done)
	})
}

// close drops the terminal at once.
func (c *termConn) close() {
	c.end(nil)
	_ = c.conn.Close()
}

// write sends the list's entries from the terminal's bookmark on, until
// the list closes (all sent) or the terminal goes, then its last message.
func (c *termConn) write(l *msgList) {
	defer close(c.flushed)
	defer func() { _ = c.conn.Close() }()
	enc := json.NewEncoder(c.conn)
	var mark int64
	for {
		out, next, ok := l.read(mark, c.done)
		if !ok {
			break
		}
		for _, m := range out {
			if m.Type == msgState {
				m.Ref, m.Machine, m.Path = c.about.Ref, c.about.Machine, c.about.Path
			}
			if err := enc.Encode(m); err != nil {
				return // the terminal went
			}
		}
		mark = next
	}
	c.mu.Lock()
	last := c.last
	c.mu.Unlock()
	if last != nil {
		if err := enc.Encode(*last); err != nil {
			return // the terminal went: its connection closes either way
		}
	}
}

// attach serves a terminal on conn.
func (h *host) attach(conn net.Conn) {
	c := newTermConn(conn, wireMsg{Ref: h.cfg.Program + ":" + h.id, Machine: h.cfg.Machine, Path: h.cfg.Project.Repo})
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
func rejectEnded(c *termConn) { c.end(&wireMsg{Type: msgEnded}) }

// welcome counts a terminal in; its writer gives it the state and the
// session so far.
func (h *host) welcome(c *termConn) {
	h.terms[c] = true
	h.event("terminal.attached", map[string]string{keyMachine: h.cfg.Machine})
	h.terminalsChanged()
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

// closeTerminals tells every terminal the session ended (with the
// agent's exit status) and closes them: once the transcript is finished,
// so a terminal's /exit returns after the session's last event went. It
// waits, within termFlush, for their writers to send it: the host's
// process exits next, and a terminal that sees its connection close
// without "ended" reports the session ended unexpectedly. The loop has
// ended: no other goroutine uses h.terms.
func (h *host) closeTerminals() {
	h.msgs.add(wireMsg{Type: msgEnded, Code: h.exitCode})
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
