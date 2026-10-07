// Package acpclient is a small client for the Agent Client Protocol (ACP):
// newline-delimited JSON-RPC 2.0 over an agent subprocess's stdio.
package acpclient

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
)

// ErrClosed is the Conn.Err value after Close was called.
var ErrClosed = errors.New("acpclient: connection closed")

// maxLineSize is the largest single message the read loop accepts.
const maxLineSize = 16 << 20

// RPCError is a JSON-RPC error object.
type RPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *RPCError) Error() string {
	return fmt.Sprintf("rpc error %d: %s", e.Code, e.Message)
}

// Handler receives messages initiated by the agent.
type Handler interface {
	// Notification is called in order on the read goroutine, so it should
	// return quickly and must not call Conn.Call synchronously (the response
	// could never be read: deadlock).
	Notification(method string, params json.RawMessage)
	// Request is called in its own goroutine and may block. The returned
	// result (or error) is sent back to the agent. It gets no context and may
	// outlive Close; callers must unblock their own handlers on shutdown.
	Request(method string, params json.RawMessage) (result any, err *RPCError)
}

// Conn is a JSON-RPC connection to an agent.
type Conn struct {
	r io.Reader
	w io.Writer
	h Handler

	writeMu sync.Mutex // serializes writes
	closed  atomic.Bool

	mu      sync.Mutex // guards nextID and pending
	nextID  int64
	pending map[string]chan response

	done      chan struct{}
	closeOnce sync.Once
	closeErr  error
	termErr   error // why the read loop ended; valid once done is closed
}

type response struct {
	result json.RawMessage
	err    *RPCError
}

// message is the union of all JSON-RPC message shapes.
type message struct {
	ID     json.RawMessage `json:"id,omitempty"`
	Method string          `json:"method,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *RPCError       `json:"error,omitempty"`
}

// New returns a Conn that reads messages from r and writes them to w, and
// starts its read loop.
func New(r io.Reader, w io.Writer, h Handler) *Conn {
	c := &Conn{r: r, w: w, h: h, pending: make(map[string]chan response), done: make(chan struct{})}
	go c.readLoop()
	return c
}

// Done is closed when the read loop ends (EOF or Close).
func (c *Conn) Done() <-chan struct{} { return c.done }

// Err reports why the connection ended: nil while it is running, io.EOF if
// the agent closed its output, ErrClosed after Close, or the read error (for
// example bufio.ErrTooLong for an oversized line). It is valid once Done is
// closed.
func (c *Conn) Err() error {
	select {
	case <-c.done:
		return c.termErr
	default:
		return nil
	}
}

// Close stops the connection, failing pending calls. It closes the reader and
// writer when they implement io.Closer, which also ends an agent subprocess
// via stdin EOF. It is safe to call more than once.
func (c *Conn) Close() error {
	c.closeOnce.Do(func() {
		// Set the flag without holding writeMu: a write blocked on a stuck
		// agent holds it, and closing w is what unblocks that write.
		c.closed.Store(true)
		var errs []error
		if cl, ok := c.w.(io.Closer); ok {
			errs = append(errs, cl.Close())
		}
		if cl, ok := c.r.(io.Closer); ok {
			errs = append(errs, cl.Close())
		}
		c.closeErr = errors.Join(errs...)
	})
	return c.closeErr
}

// Call sends a request and waits for its response, unmarshaling the result
// into result when it is non-nil. An error response is returned as *RPCError.
func (c *Conn) Call(ctx context.Context, method string, params, result any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	c.nextID++
	id := fmt.Sprint(c.nextID)
	ch := make(chan response, 1)
	c.pending[id] = ch
	c.mu.Unlock()

	forget := func() {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
	}

	if err := c.write(map[string]any{"jsonrpc": "2.0", "id": json.RawMessage(id), "method": method, "params": params}); err != nil {
		forget()
		return err
	}
	select {
	case resp := <-ch:
		return finish(resp, result)
	case <-ctx.Done():
		forget()
		return ctx.Err()
	case <-c.done:
		forget()
		// The response may have been delivered just before done closed.
		select {
		case resp := <-ch:
			return finish(resp, result)
		default:
		}
		return fmt.Errorf("acpclient: connection closed: %w", c.termErr)
	}
}

func finish(resp response, result any) error {
	if resp.err != nil {
		return resp.err
	}
	if result != nil && len(resp.result) > 0 {
		return json.Unmarshal(resp.result, result)
	}
	return nil
}

// Notify sends a notification, which has no response.
func (c *Conn) Notify(method string, params any) error {
	return c.write(map[string]any{"jsonrpc": "2.0", "method": method, "params": params})
}

// write marshals v as one compact line and writes it.
func (c *Conn) write(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed.Load() {
		return ErrClosed
	}
	_, err = c.w.Write(b)
	return err
}

func (c *Conn) readLoop() {
	sc := bufio.NewScanner(c.r)
	sc.Buffer(make([]byte, 0, 64*1024), maxLineSize)
	for sc.Scan() {
		var m message
		if json.Unmarshal(sc.Bytes(), &m) != nil {
			continue
		}
		switch {
		case m.Method == "" && len(m.ID) > 0:
			c.deliver(m)
		case len(m.ID) > 0:
			go c.serve(m)
		case m.Method != "":
			c.h.Notification(m.Method, m.Params)
		}
	}
	switch err := sc.Err(); {
	case c.closed.Load():
		c.termErr = ErrClosed
	case err != nil:
		c.termErr = err
		_ = c.Close() // stop the writer too; stdout is no longer drained
	default:
		c.termErr = io.EOF
	}
	close(c.done)
}

func (c *Conn) deliver(m message) {
	id := string(m.ID)
	c.mu.Lock()
	ch, ok := c.pending[id]
	delete(c.pending, id)
	c.mu.Unlock()
	if ok {
		ch <- response{result: m.Result, err: m.Error}
	}
}

// serve answers an agent request, echoing its id verbatim.
func (c *Conn) serve(m message) {
	result, rpcErr := c.h.Request(m.Method, m.Params)
	resp := map[string]any{"jsonrpc": "2.0", "id": m.ID}
	if rpcErr != nil {
		resp["error"] = rpcErr
	} else {
		resp["result"] = result // nil marshals as null
	}
	_ = c.write(resp) // fails only once the connection is closed
}
