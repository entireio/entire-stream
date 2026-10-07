package acpclient

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

const waitTimeout = 5 * time.Second

// fakeAgent is the agent side of a pair of pipes connected to a Conn.
type fakeAgent struct {
	t  *testing.T
	in *bufio.Reader // lines the client wrote
	w  io.Writer     // lines sent to the client
	cw *io.PipeWriter
}

type recorder struct {
	mu      sync.Mutex
	notes   []string
	noteCh  chan struct{}
	handler func(method string, params json.RawMessage) (any, *RPCError)
}

func newRecorder() *recorder { return &recorder{noteCh: make(chan struct{}, 1024)} }

func (r *recorder) Notification(method string, params json.RawMessage) {
	r.mu.Lock()
	r.notes = append(r.notes, method+" "+string(params))
	r.mu.Unlock()
	r.noteCh <- struct{}{}
}

func (r *recorder) Request(method string, params json.RawMessage) (any, *RPCError) {
	if r.handler != nil {
		return r.handler(method, params)
	}
	return nil, &RPCError{Code: -32601, Message: "no handler"}
}

func (r *recorder) notesCopy() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.notes...)
}

func newPair(t *testing.T, h Handler) (*Conn, *fakeAgent) {
	t.Helper()
	// client reads from agentOut, writes to agentIn.
	agentOutR, agentOutW := io.Pipe()
	agentInR, agentInW := io.Pipe()
	c := New(agentOutR, agentInW, h)
	t.Cleanup(func() {
		_ = c.Close()
		_ = agentOutW.Close()
		_ = agentInR.Close()
	})
	return c, &fakeAgent{t: t, in: bufio.NewReader(agentInR), w: agentOutW, cw: agentOutW}
}

func (a *fakeAgent) readLine() map[string]json.RawMessage {
	a.t.Helper()
	line, err := a.in.ReadString('\n')
	if err != nil {
		a.t.Errorf("agent read: %v", err)
		return nil
	}
	if strings.Count(line, "\n") != 1 {
		a.t.Errorf("not a single line: %q", line)
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal([]byte(line), &m); err != nil {
		a.t.Errorf("bad json %q: %v", line, err)
	}
	return m
}

func (a *fakeAgent) send(s string) {
	a.t.Helper()
	if _, err := io.WriteString(a.w, s+"\n"); err != nil {
		a.t.Errorf("agent write: %v", err)
	}
}

func wait(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(waitTimeout):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func asyncCall(c *Conn, ctx context.Context, method string, params, result any) <-chan error {
	ch := make(chan error, 1)
	go func() { ch <- c.Call(ctx, method, params, result) }()
	return ch
}

func recvErr(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(waitTimeout):
		t.Fatal("timed out waiting for call")
		return nil
	}
}

func TestCallReturnsResult(t *testing.T) {
	c, a := newPair(t, newRecorder())
	var got struct{ OK bool }
	done := asyncCall(c, context.Background(), "initialize", map[string]int{"v": 1}, &got)

	m := a.readLine()
	if string(m["jsonrpc"]) != `"2.0"` || string(m["method"]) != `"initialize"` || string(m["params"]) != `{"v":1}` {
		t.Fatalf("unexpected request: %v", m)
	}
	a.send(fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"result":{"OK":true}}`, m["id"]))
	if err := recvErr(t, done); err != nil {
		t.Fatal(err)
	}
	if !got.OK {
		t.Fatal("result not unmarshaled")
	}
}

func TestCallReturnsRPCError(t *testing.T) {
	c, a := newPair(t, newRecorder())
	done := asyncCall(c, context.Background(), "x", nil, nil)
	m := a.readLine()
	a.send(fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"error":{"code":-32601,"message":"nope"}}`, m["id"]))
	err := recvErr(t, done)
	var rpcErr *RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != -32601 || rpcErr.Message != "nope" {
		t.Fatalf("got %v", err)
	}
}

func TestNotificationsDeliveredInOrder(t *testing.T) {
	rec := newRecorder()
	c, a := newPair(t, rec)
	done := asyncCall(c, context.Background(), "x", nil, nil)
	m := a.readLine()
	go func() {
		for i := 0; i < 100; i++ {
			a.send(fmt.Sprintf(`{"jsonrpc":"2.0","method":"session/update","params":{"n":%d}}`, i))
		}
		a.send(fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"result":null}`, m["id"]))
	}()
	if err := recvErr(t, done); err != nil {
		t.Fatal(err)
	}
	notes := rec.notesCopy()
	if len(notes) != 100 {
		t.Fatalf("got %d notifications", len(notes))
	}
	for i, n := range notes {
		if want := fmt.Sprintf(`session/update {"n":%d}`, i); n != want {
			t.Fatalf("notes[%d]=%q want %q", i, n, want)
		}
	}
}

func TestBlockingRequestDoesNotStallCall(t *testing.T) {
	rec := newRecorder()
	started := make(chan struct{})
	release := make(chan struct{})
	rec.handler = func(string, json.RawMessage) (any, *RPCError) {
		close(started)
		<-release
		return map[string]string{"outcome": "ok"}, nil
	}
	c, a := newPair(t, rec)

	a.send(`{"jsonrpc":"2.0","id":1,"method":"session/request_permission","params":{}}`)
	wait(t, started, "request handler")

	done := asyncCall(c, context.Background(), "x", nil, nil)
	m := a.readLine()
	a.send(`{"jsonrpc":"2.0","method":"session/update","params":{}}`)
	a.send(fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"result":null}`, m["id"]))
	if err := recvErr(t, done); err != nil {
		t.Fatal(err)
	}
	wait(t, rec.noteCh, "notification")

	close(release)
	resp := a.readLine()
	if string(resp["id"]) != "1" || string(resp["result"]) != `{"outcome":"ok"}` {
		t.Fatalf("unexpected response: %v", resp)
	}
}

func TestCloseUnblocksReadLoop(t *testing.T) {
	c, _ := newPair(t, newRecorder())
	pending := asyncCall(c, context.Background(), "x", nil, nil)
	// Whether Close lands before or after registration, the call must fail.
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	wait(t, c.Done(), "Done")
	if err := recvErr(t, pending); err == nil {
		t.Fatal("pending call should fail")
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := c.Call(context.Background(), "x", nil, nil); err == nil {
		t.Fatal("Call after Close should fail")
	}
	if err := c.Notify("x", nil); err == nil {
		t.Fatal("Notify after Close should fail")
	}
}

func TestAgentRequestIsAnswered(t *testing.T) {
	rec := newRecorder()
	rec.handler = func(method string, params json.RawMessage) (any, *RPCError) {
		if strings.Contains(string(params), "fail") {
			return nil, &RPCError{Code: -32000, Message: "boom"}
		}
		if strings.Contains(string(params), "nil") {
			return nil, nil
		}
		return map[string]string{"m": method}, nil
	}
	_, a := newPair(t, rec)

	a.send(`{"jsonrpc":"2.0","id":7,"method":"session/request_permission","params":{}}`)
	m := a.readLine()
	if string(m["id"]) != "7" || string(m["result"]) != `{"m":"session/request_permission"}` || string(m["jsonrpc"]) != `"2.0"` {
		t.Fatalf("unexpected: %v", m)
	}

	a.send(`{"jsonrpc":"2.0","id":8,"method":"m","params":{"fail":true}}`)
	m = a.readLine()
	var e RPCError
	if err := json.Unmarshal(m["error"], &e); err != nil || e.Code != -32000 || e.Message != "boom" || string(m["id"]) != "8" {
		t.Fatalf("unexpected: %v", m)
	}

	a.send(`{"jsonrpc":"2.0","id":"abc","method":"m","params":{"nil":true}}`)
	m = a.readLine()
	if string(m["id"]) != `"abc"` || string(m["result"]) != "null" {
		t.Fatalf("unexpected: %v", m)
	}
}

func TestConcurrentCallsMatchIDs(t *testing.T) {
	c, a := newPair(t, newRecorder())
	const n = 20
	type res struct {
		i   int
		err error
		got int
	}
	out := make(chan res, n)
	for i := 0; i < n; i++ {
		go func() {
			var got int
			err := c.Call(context.Background(), "echo", map[string]int{"i": i}, &got)
			out <- res{i, err, got}
		}()
	}
	type req struct {
		id string
		i  int
	}
	var reqs []req
	for range n {
		m := a.readLine()
		var p struct{ I int }
		if err := json.Unmarshal(m["params"], &p); err != nil {
			t.Fatal(err)
		}
		reqs = append(reqs, req{string(m["id"]), p.I})
	}
	for k := len(reqs) - 1; k >= 0; k-- { // reverse order
		a.send(fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"result":%d}`, reqs[k].id, reqs[k].i*10))
	}
	for range n {
		select {
		case r := <-out:
			if r.err != nil || r.got != r.i*10 {
				t.Fatalf("call %d: got %d err %v", r.i, r.got, r.err)
			}
		case <-time.After(waitTimeout):
			t.Fatal("timeout")
		}
	}
}

func TestCallContextCancel(t *testing.T) {
	c, a := newPair(t, newRecorder())
	ctx, cancel := context.WithCancel(context.Background())
	done := asyncCall(c, ctx, "x", nil, nil)
	m := a.readLine()
	cancel()
	if err := recvErr(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	// A late response for the cancelled call is ignored; the connection still works.
	a.send(fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"result":1}`, m["id"]))
	done = asyncCall(c, context.Background(), "y", nil, nil)
	m = a.readLine()
	a.send(fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"result":1}`, m["id"]))
	if err := recvErr(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestPendingCallsFailOnEOF(t *testing.T) {
	c, a := newPair(t, newRecorder())
	done := asyncCall(c, context.Background(), "x", nil, nil)
	a.readLine()
	_ = a.cw.Close()
	err := recvErr(t, done)
	if err == nil || !strings.Contains(err.Error(), "closed") {
		t.Fatalf("got %v", err)
	}
	wait(t, c.Done(), "Done")
}

func TestMalformedLinesSkipped(t *testing.T) {
	rec := newRecorder()
	c, a := newPair(t, rec)
	done := asyncCall(c, context.Background(), "x", nil, nil)
	m := a.readLine()
	a.send(`not json`)
	a.send(``)
	a.send(fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"result":null}`, m["id"]))
	if err := recvErr(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestMessagesAreSingleLines(t *testing.T) {
	c, a := newPair(t, newRecorder())
	go func() { _ = c.Notify("note", map[string]string{"text": "a\nb"}) }()
	line, err := a.in.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(line, "\n") != 1 || !strings.Contains(line, `a\nb`) {
		t.Fatalf("bad line %q", line)
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal([]byte(line), &m); err != nil {
		t.Fatal(err)
	}
	if _, hasID := m["id"]; hasID || string(m["jsonrpc"]) != `"2.0"` {
		t.Fatalf("bad notification: %v", m)
	}
}

// blockingWriter blocks in Write until Close, signalling when a write starts.
type blockingWriter struct {
	entered chan struct{}
	closed  chan struct{}
	once    sync.Once
}

func newBlockingWriter() *blockingWriter {
	return &blockingWriter{entered: make(chan struct{}, 8), closed: make(chan struct{})}
}

func (b *blockingWriter) Write([]byte) (int, error) {
	b.entered <- struct{}{}
	<-b.closed
	return 0, io.ErrClosedPipe
}

func (b *blockingWriter) Close() error {
	b.once.Do(func() { close(b.closed) })
	return nil
}

func TestCloseUnblocksBlockedWrite(t *testing.T) {
	pr, pw := io.Pipe()
	defer pw.Close()
	w := newBlockingWriter()
	c := New(pr, w, newRecorder())
	call := asyncCall(c, context.Background(), "x", nil, nil)
	wait(t, w.entered, "write to start")

	closed := make(chan struct{})
	go func() { _ = c.Close(); close(closed) }()
	wait(t, closed, "Close to return")
	if err := recvErr(t, call); err == nil {
		t.Fatal("blocked call should fail")
	}
	wait(t, c.Done(), "Done")
}

func TestErrReportsTermination(t *testing.T) {
	c, a := newPair(t, newRecorder())
	if c.Err() != nil {
		t.Fatalf("Err before termination: %v", c.Err())
	}
	_ = a.cw.Close()
	wait(t, c.Done(), "Done")
	if !errors.Is(c.Err(), io.EOF) {
		t.Fatalf("Err after EOF = %v", c.Err())
	}

	c2, _ := newPair(t, newRecorder())
	_ = c2.Close()
	wait(t, c2.Done(), "Done")
	if !errors.Is(c2.Err(), ErrClosed) {
		t.Fatalf("Err after Close = %v", c2.Err())
	}
}

func TestOversizedLineFailsConnection(t *testing.T) {
	c, a := newPair(t, newRecorder())
	done := asyncCall(c, context.Background(), "x", nil, nil)
	a.readLine()
	go func() { _, _ = io.WriteString(a.w, strings.Repeat("a", 17<<20)+"\n") }()

	err := recvErr(t, done)
	if !errors.Is(err, bufio.ErrTooLong) {
		t.Fatalf("call error = %v", err)
	}
	wait(t, c.Done(), "Done")
	if !errors.Is(c.Err(), bufio.ErrTooLong) {
		t.Fatalf("Err = %v", c.Err())
	}
	// The connection closed itself: the agent's stdin sees EOF.
	if _, err := a.in.ReadString('\n'); err == nil {
		t.Fatal("expected agent stdin to be closed")
	}
}

// respondThenEOFWriter answers the first request with a result, then EOF, and
// returns only once the connection's read loop has ended, so Call reaches its
// select with both the response and done ready.
type respondThenEOFWriter struct {
	pw   *io.PipeWriter
	done func() <-chan struct{}
}

func (w *respondThenEOFWriter) Write(p []byte) (int, error) {
	if _, err := io.WriteString(w.pw, `{"jsonrpc":"2.0","id":1,"result":42}`+"\n"); err != nil {
		return 0, err
	}
	_ = w.pw.Close()
	<-w.done()
	return len(p), nil
}

func TestCallPrefersDeliveredResponseOverDone(t *testing.T) {
	for i := 0; i < 50; i++ {
		pr, pw := io.Pipe()
		var c *Conn
		w := &respondThenEOFWriter{pw: pw, done: func() <-chan struct{} { return c.Done() }}
		c = New(pr, w, newRecorder())
		var got int
		if err := c.Call(context.Background(), "x", nil, &got); err != nil || got != 42 {
			t.Fatalf("iteration %d: got %d, err %v", i, got, err)
		}
	}
}

func TestCallIDsIncrease(t *testing.T) {
	c, a := newPair(t, newRecorder())
	var ids []int
	for range 3 {
		done := asyncCall(c, context.Background(), "x", nil, nil)
		m := a.readLine()
		var id int
		if err := json.Unmarshal(m["id"], &id); err != nil {
			t.Fatalf("id not a number: %s", m["id"])
		}
		ids = append(ids, id)
		a.send(fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"result":null}`, id))
		if err := recvErr(t, done); err != nil {
			t.Fatal(err)
		}
	}
	if !(ids[0] < ids[1] && ids[1] < ids[2]) {
		t.Fatalf("ids not increasing: %v", ids)
	}
}

func TestCallWithCancelledContextWritesNothing(t *testing.T) {
	c, a := newPair(t, newRecorder())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.Call(ctx, "x", nil, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	go func() { _ = c.Notify("marker", nil) }()
	if m := a.readLine(); string(m["method"]) != `"marker"` {
		t.Fatalf("a request was written: %v", m)
	}
}
