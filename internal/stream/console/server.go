package console

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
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

// serve takes the terminals that attach until ln closes.
func (h *host) serve(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		go h.terminal(conn)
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
	gone := func() { once.Do(func() { close(done) }) }
	go h.readTerminal(conn, gone)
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
	case <-done: // the terminal went
	default: // the session ended: its last word
		_ = enc.Encode(h.msgs.lastMsg()) //nolint:errcheck,errchkjson // as above
	}
}

// readTerminal sends what a terminal sends to the loop, one bounded line
// at a time, until its connection ends (gone).
func (h *host) readTerminal(conn net.Conn, gone func()) {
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
		h.post(evInput{m})
	}
}
