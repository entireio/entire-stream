package codex

// The JSON-RPC client for Codex's shared app-server daemon, adapted from
// tools/codex-capture/rpc.go. The daemon's control socket (`codex app-server
// daemon version` → socketPath) speaks JSON-RPC over WebSocket frames, one
// message per frame, after a handshake on ws://localhost/rpc.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

const (
	// frameLimit bounds one daemon message held in memory. A larger frame
	// closes the connection (coder/websocket can't recover it): following
	// stops with a report.
	frameLimit = 64 << 20
	// queueLimit bounds the bytes of notifications queued and not yet
	// taken; past it the connection is closed with an error.
	queueLimit = 256 << 20
	// clientName labels the threads the user starts through us (Codex's
	// originator).
	clientName = "entire-stream"
)

// daemonInfo is the part of `codex app-server daemon version` we use.
type daemonInfo struct {
	Status     string `json:"status"`
	SocketPath string `json:"socketPath"`
}

// daemonSocket returns the running daemon's socket. When the daemon isn't
// running it starts it if start is set, and otherwise returns
// ErrDaemonNotRunning. codexBin is the codex binary (a name on PATH or a
// path); ErrNoCodex when it can't be found.
func daemonSocket(ctx context.Context, codexBin string, start bool) (string, error) {
	bin, err := exec.LookPath(codexBin)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrNoCodex, err)
	}
	v, running, why, err := daemonVersion(ctx, bin)
	if err != nil {
		return "", err
	}
	if running {
		return v.SocketPath, nil
	}
	if !start {
		return "", fmt.Errorf("%w (%s)", ErrDaemonNotRunning, why)
	}
	if err := startDaemon(ctx, bin); err != nil {
		return "", err
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		v, running, why, err := daemonVersion(ctx, bin)
		if err != nil {
			return "", err
		}
		if running {
			return v.SocketPath, nil
		}
		if time.Now().After(deadline) {
			return "", fmt.Errorf("the Codex app-server daemon did not come up within 15s (%s)", why)
		}
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("wait for the Codex daemon: %w", ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// daemonVersion runs `codex app-server daemon version`. A failing command or
// a status other than "running" is a daemon that isn't running (why says
// what the command said); output that isn't the expected JSON from a
// command that succeeded is an error. Its output when stopped is unverified.
func daemonVersion(ctx context.Context, bin string) (v daemonInfo, running bool, why string, err error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, bin, "app-server", "daemon", "version")
	cmd.Stderr = &stderr
	out, runErr := cmd.Output()
	if ctx.Err() != nil {
		return v, false, "", fmt.Errorf("`codex app-server daemon version`: %w", ctx.Err())
	}
	if json.Unmarshal(out, &v) != nil {
		if runErr == nil {
			return v, false, "", fmt.Errorf("unexpected `codex app-server daemon version` output: %q", out)
		}
		why = "`codex app-server daemon version`: " + runErr.Error()
		if msg := strings.TrimSpace(stderr.String() + " " + string(out)); msg != "" {
			why += ": " + msg
		}
		return v, false, why, nil
	}
	if runErr != nil || v.Status != "running" {
		why = fmt.Sprintf("status %q", v.Status)
		if runErr != nil {
			why += ", " + runErr.Error()
		}
		return v, false, why, nil
	}
	if v.SocketPath == "" {
		return v, false, "", fmt.Errorf("`codex app-server daemon version` gives no socket: %q", out)
	}
	return v, true, "", nil
}

// startDaemon runs `codex app-server daemon start`. The daemon gets its own
// process group, so the user's Ctrl-C (meant for us and Codex's UI) doesn't
// reach it. Its stderr is a temporary file, not a pipe: a forked daemon
// inherits it, and with a pipe Run would wait for the daemon to close it
// and the daemon would be left writing to a broken pipe once we stop
// reading. The file is read back for the error and removed (a daemon
// holding it writes to the unlinked file).
func startDaemon(ctx context.Context, bin string) error {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	stderr, err := os.CreateTemp("", "entire-stream-codex-start-*.log")
	if err != nil {
		return fmt.Errorf("start the Codex daemon: %w", err)
	}
	defer func() {
		_ = stderr.Close()
		_ = os.Remove(stderr.Name())
	}()
	cmd := exec.CommandContext(ctx, bin, "app-server", "daemon", "start")
	cmd.Stdin, cmd.Stdout, cmd.Stderr = nil, nil, stderr
	ownProcessGroup(cmd)
	err = cmd.Run()
	if err == nil || errors.Is(err, exec.ErrWaitDelay) { // the latter: started, I/O still held
		return nil
	}
	if msg := strings.TrimSpace(readTail(stderr, 4<<10)); msg != "" {
		return fmt.Errorf("`codex app-server daemon start`: %w: %s", err, msg)
	}
	return fmt.Errorf("`codex app-server daemon start`: %w", err)
}

// readTail returns the last n bytes of f ("" when unreadable).
func readTail(f *os.File, n int64) string {
	info, err := f.Stat()
	if err != nil {
		return ""
	}
	off := max(info.Size()-n, 0)
	b := make([]byte, info.Size()-off)
	k, _ := f.ReadAt(b, off) //nolint:errcheck // a short read still says something
	return string(b[:k])
}

// notification is a JSON-RPC notification from the daemon.
type notification struct {
	Method string
	Params json.RawMessage
}

// rpcMsg is any JSON-RPC message from the daemon.
type rpcMsg struct {
	ID     json.RawMessage `json:"id,omitempty"`
	Method string          `json:"method,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *rpcError       `json:"error,omitempty"`
}

// rpcError is an error the daemon answered.
type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *rpcError) Error() string { return fmt.Sprintf("%s (code %d)", e.Message, e.Code) }

// errQueueFull closes a connection whose unread notifications exceed the
// queue's limit.
var errQueueFull = errors.New("the Codex daemon's notifications queue is full: the stream fell behind")

// conn is one observing connection to the daemon. Its read goroutine never
// blocks: replies go to their waiting call, and notifications are queued
// from dial time (bounded in bytes) until taken with notifications.
// Requests from the daemon to clients are never answered: the user's own
// Codex owns approvals.
type conn struct {
	ws       *websocket.Conn
	stopRead context.CancelFunc // ends a read blocked on a stuck daemon

	mu      sync.Mutex
	nextID  int
	pending map[string]chan rpcMsg

	qmu      sync.Mutex
	queue    []notification
	qbytes   int
	qlimit   int
	signal   chan struct{} // holds a value while the queue is non-empty
	closed   chan struct{} // closed when the read loop ends
	readErr  error         // why it ended; read after closed
	closeOne sync.Once
}

// dial connects to the daemon's socket and initializes the connection.
func dial(ctx context.Context, socket string) (*conn, error) {
	return dialQueue(ctx, socket, queueLimit)
}

// dialQueue is dial with a queue limit in bytes.
func dialQueue(ctx context.Context, socket string, qlimit int) (*conn, error) {
	hc := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", socket)
	}}}
	dctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	// The handshake response body needs no closing (coder/websocket owns it).
	ws, _, err := websocket.Dial(dctx, "ws://localhost/rpc", &websocket.DialOptions{HTTPClient: hc}) //nolint:bodyclose // see above
	if err != nil {
		return nil, fmt.Errorf("connect to the Codex daemon at %s: %w", socket, err)
	}
	ws.SetReadLimit(frameLimit)
	// The read loop outlives the dial context by design; close cancels it.
	readCtx, stopRead := context.WithCancel(context.Background())
	c := &conn{
		ws: ws, stopRead: stopRead, pending: map[string]chan rpcMsg{},
		qlimit: qlimit, signal: make(chan struct{}, 1), closed: make(chan struct{}),
	}
	go c.readLoop(readCtx)
	if err := c.initialize(ctx); err != nil {
		c.close()
		return nil, err
	}
	return c, nil
}

// readLoop reads until the connection fails, then fails the waiting calls;
// closed is closed under mu, so call never registers on an ended connection.
func (c *conn) readLoop(ctx context.Context) {
	err := c.read(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.readErr = err
	for id, ch := range c.pending {
		close(ch)
		delete(c.pending, id)
	}
	close(c.closed)
}

// read handles messages until the connection fails.
func (c *conn) read(ctx context.Context) error {
	for {
		_, data, err := c.ws.Read(ctx)
		if err != nil {
			return fmt.Errorf("the Codex daemon connection was lost: %w", err)
		}
		var m rpcMsg
		if json.Unmarshal(data, &m) != nil {
			// Dropped: if it was a reply, its call waits until its ctx ends.
			continue
		}
		switch {
		case m.Method != "" && len(m.ID) == 0: // a notification
			if !c.enqueue(notification{Method: m.Method, Params: m.Params}, len(data)) {
				_ = c.ws.CloseNow() //nolint:errcheck // closing on purpose; errQueueFull says why
				return errQueueFull
			}
		case m.Method == "" && len(m.ID) > 0: // a reply to one of our calls
			c.mu.Lock()
			ch, ok := c.pending[string(m.ID)]
			delete(c.pending, string(m.ID))
			c.mu.Unlock()
			if ok {
				ch <- m // buffered: never blocks
			}
		}
	}
}

// enqueue adds n (size bytes on the wire) to the queue; false past the
// limit.
func (c *conn) enqueue(n notification, size int) bool {
	c.qmu.Lock()
	defer c.qmu.Unlock()
	if c.qbytes+size > c.qlimit {
		return false
	}
	c.queue = append(c.queue, n)
	c.qbytes += size
	select {
	case c.signal <- struct{}{}:
	default:
	}
	return true
}

// notified has a value when notifications are queued.
func (c *conn) notified() <-chan struct{} { return c.signal }

// notifications takes every queued notification, in arrival order.
func (c *conn) notifications() []notification {
	c.qmu.Lock()
	defer c.qmu.Unlock()
	q := c.queue
	c.queue, c.qbytes = nil, 0
	select { // the queue is empty now
	case <-c.signal:
	default:
	}
	return q
}

// done is closed when the connection has ended; err says why.
func (c *conn) done() <-chan struct{} { return c.closed }

// err is why the connection ended, once done is closed (nil before).
func (c *conn) err() error {
	select {
	case <-c.closed:
	default:
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.readErr
}

// call sends a request and waits for its reply, ctx, or the connection
// ending, whichever comes first. The result is decoded into out unless out
// is nil.
//
// ctx only bounds the wait: coder/websocket closes the whole connection when
// a write's context ends mid-write, so writes get their own timeout and a
// cancelled ctx never reaches one.
func (c *conn) call(ctx context.Context, method string, params, out any) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%s: %w", method, err)
	}
	c.mu.Lock()
	select {
	case <-c.closed:
		err := c.readErr
		c.mu.Unlock()
		return fmt.Errorf("%s: %w", method, err)
	default:
	}
	c.nextID++
	n := c.nextID
	id := strconv.Itoa(n) // the daemon echoes the numeric id back as the same JSON
	ch := make(chan rpcMsg, 1)
	c.pending[id] = ch
	c.mu.Unlock()
	forget := func() {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
	}
	if err := c.write(ctx, rpcMessage(n, method, params)); err != nil {
		forget()
		return fmt.Errorf("%s: %w", method, err)
	}
	select {
	case m, ok := <-ch:
		if !ok {
			return fmt.Errorf("%s: %w", method, c.err())
		}
		if m.Error != nil {
			return fmt.Errorf("%s: %w", method, m.Error)
		}
		if out != nil {
			if err := json.Unmarshal(m.Result, out); err != nil {
				return fmt.Errorf("%s: unexpected reply: %w", method, err)
			}
		}
		return nil
	case <-ctx.Done():
		forget()
		return fmt.Errorf("%s: %w", method, ctx.Err())
	}
}

// notify sends a notification.
func (c *conn) notify(ctx context.Context, method string, params any) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%s: %w", method, err)
	}
	if err := c.write(ctx, rpcMessage(nil, method, params)); err != nil {
		return fmt.Errorf("%s: %w", method, err)
	}
	return nil
}

// writeTimeout bounds one frame's write.
const writeTimeout = 10 * time.Second

// write sends one message under a context of its own (keeping ctx's values,
// not its cancellation): a write whose context ends closes the connection.
func (c *conn) write(ctx context.Context, msg map[string]any) error {
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), writeTimeout)
	defer cancel()
	return c.ws.Write(wctx, websocket.MessageText, encodeJSON(msg)) //nolint:wrapcheck // callers wrap with the method
}

// close drops the connection (an observer needs no close handshake) and
// waits for the read loop to stop. It may be called more than once.
func (c *conn) close() {
	c.closeOne.Do(func() {
		c.stopRead()
		_ = c.ws.CloseNow() //nolint:errcheck // the connection is over either way
		<-c.closed
	})
}

// initialize performs the daemon handshake.
func (c *conn) initialize(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := c.call(ctx, "initialize", map[string]any{
		"clientInfo":   map[string]any{"name": clientName, "title": "Entire session stream (observer)", "version": version()},
		"capabilities": map[string]any{"experimentalApi": true},
	}, nil); err != nil {
		return err
	}
	return c.notify(ctx, "initialized", nil)
}

// version is this program's module version, for clientInfo.
func version() string {
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	return "dev"
}

// rpcMessage is a JSON-RPC request (id set) or notification (id nil).
func rpcMessage(id any, method string, params any) map[string]any {
	m := map[string]any{"jsonrpc": "2.0", "method": method}
	if id != nil {
		m["id"] = id
	}
	if params != nil {
		m["params"] = params
	}
	return m
}

func encodeJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err) // only maps of plain values are encoded
	}
	return b
}
