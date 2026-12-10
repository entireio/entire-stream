package console

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// listen makes session id's socket in the per-user folder: its lock first
// (one host per session on this machine: errSocketHeld), then the socket,
// this user's only. release lets the lock go once the listener closed.
func listen(ctx context.Context, id string) (ln net.Listener, socket string, release func(), err error) {
	dir, err := runDir()
	if err != nil {
		return nil, "", nil, err
	}
	socket = socketPath(dir, id)
	if err := checkSocketPath(socket); err != nil {
		return nil, "", nil, err
	}
	unlock, err := claimSocket(socket)
	if err != nil {
		return nil, socket, nil, err
	}
	ln, err = (&net.ListenConfig{}).Listen(ctx, "unix", socket)
	if err != nil {
		unlock()
		return nil, "", nil, fmt.Errorf("listen on %s: %w", socket, err)
	}
	if err := restrictSocket(socket); err != nil {
		_ = ln.Close()
		unlock()
		return nil, "", nil, fmt.Errorf("restrict %s: %w", socket, err)
	}
	return ln, socket, unlock, nil
}

// errHostAnswers is a socket whose lock another host took while
// listenWhenFree waited, and which answers: that host runs the session.
var errHostAnswers = errors.New("another host of this session took its socket and runs it")

// listenWhenFree is listen for a session whose socket's lock is held by a
// host that doesn't answer: the host of a session that just ended (it
// closed its listener, but keeps the lock until its last calls to
// entire-api went out). It tries again every `every` for up to wait, saying
// so once through onWait; errSocketHeld stands when the lock never frees.
// A host that answers on the socket while it waits (another resume of the
// session took the lock first) ends the wait: errHostAnswers.
func listenWhenFree(ctx context.Context, id string, wait, every time.Duration, onWait func(), answers func(socket string) bool) (net.Listener, string, func(), error) {
	ln, socket, release, err := listen(ctx, id)
	if !errors.Is(err, errSocketHeld) {
		return ln, socket, release, err
	}
	onWait()
	timer := time.NewTimer(wait)
	defer timer.Stop()
	tick := time.NewTicker(every)
	defer tick.Stop()
	for errors.Is(err, errSocketHeld) {
		select {
		case <-tick.C:
		case <-timer.C:
			return nil, socket, nil, err
		case <-ctx.Done():
			return nil, socket, nil, fmt.Errorf("wait for the session's previous host: %w", context.Cause(ctx))
		}
		ln, socket, release, err = listen(ctx, id)
		if errors.Is(err, errSocketHeld) && answers(socket) {
			return nil, socket, nil, errHostAnswers
		}
	}
	return ln, socket, release, err
}

// serve takes the terminals that attach until ln closes.
func (h *host) serve(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		h.wg.Go(func() { h.terminal(conn) })
	}
}

// terminal serves one attached terminal: checked to be this user's, it
// reads the message list from a fresh bookmark at its own pace, and what
// its person types goes to the loop. It never goes through the loop to
// attach: the list counts it.
func (h *host) terminal(conn net.Conn) {
	defer conn.Close()
	if err := peerIsThisUser(conn); err != nil {
		h.cfg.Log("console: refused a terminal: " + err.Error())
		return
	}
	enc := json.NewEncoder(conn)
	if _, ok := h.msgs.attach(); !ok { // the session ended
		_ = enc.Encode(h.msgs.lastMsg()) //nolint:errcheck,errchkjson // a terminal gone hears nothing
		return
	}
	h.post(evTerminals{+1})
	defer h.post(evTerminals{-1})
	defer h.msgs.detach()
	done := make(chan struct{})
	var once sync.Once
	var detached atomic.Bool
	gone := func() { once.Do(func() { close(done) }) }
	h.wg.Go(func() { h.readTerminal(conn, gone, &detached) })
	for mark := int64(fresh); ; {
		out, next, ok := h.msgs.read(mark, done)
		if !ok {
			break
		}
		for _, m := range out {
			if err := enc.Encode(m); err != nil {
				gone()
				return
			}
		}
		mark = next
	}
	select {
	case <-done: // the terminal went, or detached
		if detached.Load() {
			_ = enc.Encode(h.leaving()) //nolint:errcheck,errchkjson // as above
		}
	default: // the session ended: its last word
		_ = enc.Encode(h.msgs.lastMsg()) //nolint:errcheck,errchkjson // as above
	}
}

// leaving is what a terminal that detached is told.
func (h *host) leaving() wireMsg {
	if h.msgs.ended() { // detached as the session ended: it did not keep running
		return h.msgs.lastMsg()
	}
	return wireMsg{Type: msgDetached}
}

// readTerminal sends what a terminal sends to the loop, one bounded line
// at a time, until its connection ends or it detaches (gone).
func (h *host) readTerminal(conn net.Conn, gone func(), detached *atomic.Bool) {
	defer gone()
	br := bufio.NewReader(conn)
	for {
		line, err := readLine(br, maxTerminalLine)
		if errors.Is(err, errLineTooLong) {
			continue
		}
		if err != nil {
			return
		}
		var m wireMsg
		if json.Unmarshal(line, &m) != nil {
			continue
		}
		if m.Type == msgDetach { // the writer says detached, then closes
			detached.Store(true)
			return
		}
		h.post(evInput{m})
	}
}

// probeWait bounds the probe of a live host's socket.
const probeWait = 2 * time.Second

// answers reports whether a host listens at socket: a live host of the
// session on this machine (it holds the socket's lock).
func answers(ctx context.Context, socket string) bool {
	ctx, cancel := context.WithTimeout(ctx, probeWait)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", socket)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}
