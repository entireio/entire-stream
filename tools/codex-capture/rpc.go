package main

// JSON-RPC client for Codex's shared app-server daemon. The daemon's control
// socket (`codex app-server daemon version` → socketPath) speaks JSON-RPC
// over WebSocket frames, one message per frame, after a handshake on
// ws://localhost/rpc. Adapted from the streamlab scenario 07 watcher, with
// deadlines on every wait and a visible end when the socket goes away.
// Copied from the ACP prototype (ef1e35c) for the capture tool.

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/coder/websocket"
)

// codexDaemonInfo is the part of `codex app-server daemon version` we use.
type codexDaemonInfo struct {
	Status           string `json:"status"`
	SocketPath       string `json:"socketPath"`
	CLIVersion       string `json:"cliVersion"`
	AppServerVersion string `json:"appServerVersion"`
}

// codexDaemon asks the Codex CLI where the running daemon's socket is,
// starting the daemon first if it isn't running.
func codexDaemon(ctx context.Context) (codexDaemonInfo, error) {
	if v, err := daemonVersion(ctx); err == nil && v.Status == "running" {
		return v, nil
	}
	if err := startDaemon(ctx); err != nil {
		return codexDaemonInfo{}, err
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		v, err := daemonVersion(ctx)
		if err == nil && v.Status == "running" {
			return v, nil
		}
		if time.Now().After(deadline) {
			if err == nil {
				err = fmt.Errorf("the Codex app-server daemon is %q", v.Status)
			}
			return v, fmt.Errorf("the Codex daemon did not come up within 15s: %w", err)
		}
		select {
		case <-ctx.Done():
			return v, fmt.Errorf("wait for the Codex daemon: %w", ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// daemonVersion runs `codex app-server daemon version`.
func daemonVersion(ctx context.Context) (codexDaemonInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var v codexDaemonInfo
	out, err := exec.CommandContext(ctx, "codex", "app-server", "daemon", "version").Output()
	if err != nil {
		return v, fmt.Errorf("`codex app-server daemon version`: %w", err)
	}
	if err := json.Unmarshal(out, &v); err != nil || v.SocketPath == "" {
		return v, fmt.Errorf("unexpected `codex app-server daemon version` output: %s", out)
	}
	return v, nil
}

// startDaemon runs `codex app-server daemon start`. The daemon gets its own
// process group, so the user's Ctrl-C (meant for this tool) doesn't stop it
// before the history is collected; WaitDelay bounds the wait for a forked
// daemon that holds an inherited pipe.
func startDaemon(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "codex", "app-server", "daemon", "start")
	cmd.Stdin, cmd.Stdout, cmd.Stderr = nil, nil, os.Stderr
	cmd.WaitDelay = 5 * time.Second
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("`codex app-server daemon start`: %w", err)
	}
	return nil
}

// rpcMsg is any JSON-RPC message from the daemon.
type rpcMsg struct {
	ID     json.RawMessage `json:"id,omitempty"`
	Method string          `json:"method,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *rpcError       `json:"error,omitempty"`

	seq uint64 // arrival order on this connection, set by the read loop
	raw []byte // the message as received
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *rpcError) Error() string { return fmt.Sprintf("%s (code %d)", e.Message, e.Code) }

// codexConn is one observing connection to the daemon. Every message,
// notifications, server requests and responses to our own calls, goes to
// onMessage on the read goroutine (before a response reaches its call); it
// must not block for long. Server requests are never answered: the user's own
// Codex client owns approvals.
type codexConn struct {
	ws        *websocket.Conn
	onMessage func(raw []byte, m rpcMsg)
	stopRead  context.CancelFunc // ends a read blocked on a stuck daemon

	mu      sync.Mutex
	nextID  int
	pending map[string]chan rpcMsg

	done chan struct{} // closed when the read loop ends
	err  error         // why it ended; read after done
	seq  uint64        // messages read so far (read loop only)
}

func dialCodex(ctx context.Context, sock string, onMessage func([]byte, rpcMsg)) (*codexConn, error) {
	hc := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", sock)
	}}}
	dctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	// The handshake response body needs no closing (coder/websocket owns it).
	ws, _, err := websocket.Dial(dctx, "ws://localhost/rpc", &websocket.DialOptions{HTTPClient: hc}) //nolint:bodyclose // see above
	if err != nil {
		return nil, fmt.Errorf("connect to the Codex daemon at %s: %w", sock, err)
	}
	ws.SetReadLimit(codexFrameLimit)
	// The read loop outlives the dial context by design; close cancels it.
	readCtx, stopRead := context.WithCancel(context.Background())
	c := &codexConn{ws: ws, onMessage: onMessage, pending: map[string]chan rpcMsg{}, done: make(chan struct{}), stopRead: stopRead}
	go c.readLoop(readCtx)
	return c, nil
}

func (c *codexConn) readLoop(ctx context.Context) {
	defer close(c.done)
	for {
		_, data, err := c.ws.Read(ctx)
		if err != nil {
			c.err = err
			c.mu.Lock()
			for id, ch := range c.pending {
				close(ch)
				delete(c.pending, id)
			}
			c.mu.Unlock()
			return
		}
		var m rpcMsg
		if json.Unmarshal(data, &m) != nil {
			continue
		}
		c.seq++
		m.seq, m.raw = c.seq, data
		if c.onMessage != nil {
			c.onMessage(data, m)
		}
		if m.Method == "" && len(m.ID) > 0 { // a response to one of our calls
			c.mu.Lock()
			ch, ok := c.pending[string(m.ID)]
			delete(c.pending, string(m.ID))
			c.mu.Unlock()
			if ok {
				ch <- m
			}
			continue
		}
	}
}

// call sends a request and waits for its response, ctx, or the socket
// closing, whichever comes first.
func (c *codexConn) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	m, err := c.callMsg(ctx, method, params)
	return m.Result, err
}

// callMsg is call returning the whole response, with its arrival seq.
func (c *codexConn) callMsg(ctx context.Context, method string, params any) (rpcMsg, error) {
	c.mu.Lock()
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
	b := encodeJSON(rpcMessage(n, method, params))
	if err := c.ws.Write(ctx, websocket.MessageText, b); err != nil {
		forget()
		return rpcMsg{}, fmt.Errorf("%s: %w", method, err)
	}
	select {
	case m, ok := <-ch:
		if !ok {
			return rpcMsg{}, fmt.Errorf("%s: the Codex daemon closed the connection", method)
		}
		if m.Error != nil {
			return m, fmt.Errorf("%s: %w", method, m.Error)
		}
		return m, nil
	case <-ctx.Done():
		forget()
		return rpcMsg{}, fmt.Errorf("%s: %w", method, ctx.Err())
	}
}

func (c *codexConn) notify(ctx context.Context, method string, params any) error {
	if err := c.ws.Write(ctx, websocket.MessageText, encodeJSON(rpcMessage(nil, method, params))); err != nil {
		return fmt.Errorf("%s: %w", method, err)
	}
	return nil
}

// close ends the connection and waits for the read loop to stop: a normal
// close handshake first, then (after 2s) cancelling the read and dropping
// the socket, which makes a read blocked on a stuck daemon return.
func (c *codexConn) close() {
	_ = c.ws.Close(websocket.StatusNormalClosure, "bye")
	select {
	case <-c.done:
	case <-time.After(2 * time.Second):
		c.stopRead()
		_ = c.ws.CloseNow() //nolint:errcheck // forcing a stuck close; nothing else to do
		<-c.done
	}
	c.stopRead()
}

// initialize performs the daemon handshake.
func (c *codexConn) initialize(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := c.call(ctx, "initialize", map[string]any{
		"clientInfo":   map[string]any{fieldName: clientName, fieldTitle: "Entire session stream (observer)", fieldVersion: toolVersion},
		"capabilities": map[string]any{"experimentalApi": true},
	}); err != nil {
		return err
	}
	return c.notify(ctx, "initialized", nil)
}

// codexThread is the thread metadata we read (Thread in the app-server v2 schema).
type codexThread struct {
	ID             string `json:"id"`
	Cwd            string `json:"cwd"`
	Name           string `json:"name"`
	Preview        string `json:"preview"`
	UpdatedAt      int64  `json:"updatedAt"`
	ParentThreadID string `json:"parentThreadId"` // set only for subagents
	ForkedFromID   string `json:"forkedFromId"`   // a fork, not ancestry
	AgentNickname  string `json:"agentNickname"`
	AgentRole      string `json:"agentRole"`
	Path           string `json:"path"` // nullable and unstable in the schema
	Status         struct {
		Type        string   `json:"type"`
		ActiveFlags []string `json:"activeFlags"`
	} `json:"status"`
}

// readThread reads a thread's metadata without its turns: read-only, it
// neither subscribes nor resumes the thread. It returns the raw result too.
func readThread(ctx context.Context, c *codexConn, id string) (codexThread, json.RawMessage, error) {
	res, err := c.call(ctx, "thread/read", map[string]any{fieldThreadID: id, "includeTurns": false})
	if err != nil {
		return codexThread{}, nil, err
	}
	var r struct {
		Thread codexThread `json:"thread"`
	}
	decodeLenient(res, &r)
	return r.Thread, res, nil
}

// codexFrameLimit bounds one daemon message held in memory.
const codexFrameLimit = 64 << 20

const (
	fieldName     = "name"
	fieldTitle    = "title"
	fieldVersion  = "version"
	fieldThreadID = "threadId"
	clientName    = "entire-codex-capture"
	toolVersion   = "dev"
)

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

// decodeLenient decodes what it can; the daemon's shapes vary by version.
func decodeLenient(raw json.RawMessage, v any) { _ = json.Unmarshal(raw, v) } //nolint:errcheck // lenient by design
