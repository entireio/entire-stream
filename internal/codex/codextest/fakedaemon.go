// Package codextest is an in-process fake of Codex's app-server daemon for
// tests: an HTTP server on a temporary unix socket that accepts a WebSocket
// at /rpc and answers the JSON-RPC requests the Codex stream sends, with the
// shapes the real daemon sent in Task 0's capture (hand-written data only).
// It pushes notifications to every connection or to a thread's subscribers,
// records every request, and can drop its connections. ServeControl adds a
// plain-HTTP control socket, so a fake `codex` script can push notifications
// with `curl --unix-socket`.
package codextest

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// Thread is the part of the daemon's Thread the stream reads. Source is raw:
// a subagent's source is an object, other sources are strings.
type Thread struct {
	ID             string          `json:"id"`
	CWD            string          `json:"cwd"`
	CreatedAt      int64           `json:"createdAt"` // Unix seconds
	UpdatedAt      int64           `json:"updatedAt"` // Unix seconds
	Model          string          `json:"model"`
	Name           string          `json:"name,omitempty"`
	Source         json.RawMessage `json:"source,omitempty"`
	ThreadSource   string          `json:"threadSource"`
	Ephemeral      bool            `json:"ephemeral"`
	ParentThreadID string          `json:"parentThreadId,omitempty"`
	Path           string          `json:"path,omitempty"`
}

// MarshalJSON sends an empty ThreadSource as null, as thread/list's
// threads have it.
func (th Thread) MarshalJSON() ([]byte, error) {
	type plain Thread
	var source any
	if th.ThreadSource != "" {
		source = th.ThreadSource
	}
	return json.Marshal(struct { //nolint:wrapcheck // the encoder's own error
		plain

		ThreadSource any `json:"threadSource"`
	}{plain(th), source})
}

// Notification is a JSON-RPC notification the daemon pushes.
type Notification struct {
	Method string `json:"method"`
	Params any    `json:"params,omitempty"`
}

// Request is a request or notification a client sent, as received.
type Request struct {
	Method string
	Params json.RawMessage
}

// rpcError codes the daemon uses.
const (
	codeInvalidRequest = -32600
	codeNoMethod       = -32601
	codeInvalidParams  = -32602
	fieldData          = "data"
	fieldNextCursor    = "nextCursor"
)

// Daemon is the fake daemon. Its methods are safe for concurrent use.
type Daemon struct {
	t      testing.TB
	dir    string
	socket string
	srv    *http.Server

	mu          sync.Mutex
	conns       map[*client]bool
	loaded      []string
	pageSize    int // thread/loaded/list page size; 0: everything in one page
	threads     map[string]Thread
	unreadable  map[string]bool
	unresumable map[string]bool
	listed      []Thread
	history     map[string][]json.RawMessage
	hooks       map[string]func(json.RawMessage) []Notification
	requests    []Request
}

// client is one WebSocket connection to the fake.
type client struct {
	ws     *websocket.Conn
	ctx    context.Context
	cancel context.CancelFunc
	subs   map[string]bool // threads subscribed with thread/resume (guarded by Daemon.mu)
}

// New starts a fake daemon; t's cleanup stops it.
func New(t testing.TB) *Daemon {
	t.Helper()
	d := &Daemon{
		t: t, dir: shortTempDir(t),
		conns: map[*client]bool{}, threads: map[string]Thread{},
		unreadable: map[string]bool{}, unresumable: map[string]bool{},
		history: map[string][]json.RawMessage{}, hooks: map[string]func(json.RawMessage) []Notification{},
	}
	d.socket = filepath.Join(d.dir, "d.sock")
	mux := http.NewServeMux()
	mux.HandleFunc("/rpc", d.serveRPC)
	d.srv = d.serve(d.socket, mux)
	t.Cleanup(func() {
		d.DropAll()
		_ = d.srv.Close()
	})
	return d
}

// shortTempDir is a temporary folder short enough for a unix socket path
// (104 bytes on macOS), removed by t's cleanup.
func shortTempDir(t testing.TB) string {
	t.Helper()
	base := ""
	if len(os.TempDir()) > 60 {
		base = "/tmp"
	}
	dir, err := os.MkdirTemp(base, "cx") //nolint:usetesting // t.TempDir is too long for a socket path on macOS
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func (d *Daemon) serve(socket string, h http.Handler) *http.Server {
	d.t.Helper()
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "unix", socket)
	if err != nil {
		d.t.Fatal(err)
	}
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}
	go srv.Serve(l) //nolint:errcheck // returns ErrServerClosed at cleanup
	return srv
}

// Socket is the daemon's socket path (what `codex app-server daemon
// version` reports as socketPath).
func (d *Daemon) Socket() string { return d.socket }

// SetLoaded sets thread/loaded/list's answer.
func (d *Daemon) SetLoaded(ids ...string) {
	d.mu.Lock()
	d.loaded = slices.Clone(ids)
	d.mu.Unlock()
}

// SetPageSize makes thread/loaded/list answer n IDs per page (0: all).
func (d *Daemon) SetPageSize(n int) {
	d.mu.Lock()
	d.pageSize = n
	d.mu.Unlock()
}

// SetThread sets what thread/read and thread/resume answer for th.ID. A new
// thread is readable and resumable.
func (d *Daemon) SetThread(th Thread) {
	d.mu.Lock()
	d.threads[th.ID] = th
	d.mu.Unlock()
}

// SetReadable makes thread/read, thread/resume and thread/turns/list fail
// for id with "no rollout found" while false (the old daemon's behaviour
// for a new thread before its first turn is saved).
func (d *Daemon) SetReadable(id string, readable bool) {
	d.mu.Lock()
	d.unreadable[id] = !readable
	d.mu.Unlock()
}

// SetResumable makes only thread/resume fail for id with "no rollout found"
// while false: Task 0's daemon reads a new --remote thread at once but
// can't subscribe it until its first turn is saved.
func (d *Daemon) SetResumable(id string, resumable bool) {
	d.mu.Lock()
	d.unresumable[id] = !resumable
	d.mu.Unlock()
}

// SetThreads sets thread/list's threads (filtered by the request's cwd and
// sourceKinds, sorted by updatedAt, newest first, paged by its limit and
// cursor).
func (d *Daemon) SetThreads(threads ...Thread) {
	d.mu.Lock()
	d.listed = slices.Clone(threads)
	d.mu.Unlock()
}

// SetHistory sets thread/turns/list's turns for id, oldest first, each a
// Turn as the daemon sends it.
func (d *Daemon) SetHistory(id string, turns []json.RawMessage) {
	d.mu.Lock()
	d.history[id] = slices.Clone(turns)
	d.mu.Unlock()
}

// OnRequest runs f for every request of method that succeeds; the
// notifications it returns are sent to the requesting connection before
// the reply (as items the daemon emits while thread/resume runs).
func (d *Daemon) OnRequest(method string, f func(params json.RawMessage) []Notification) {
	d.mu.Lock()
	d.hooks[method] = f
	d.mu.Unlock()
}

// Broadcast sends a notification to every connection (as thread/started).
func (d *Daemon) Broadcast(method string, params any) {
	d.send(func(*client) bool { return true }, Notification{Method: method, Params: params})
}

// ToSubscribers sends a notification to the connections subscribed to
// threadID (as item notifications).
func (d *Daemon) ToSubscribers(threadID, method string, params any) {
	d.send(func(c *client) bool { return c.subs[threadID] }, Notification{Method: method, Params: params})
}

func (d *Daemon) send(to func(*client) bool, n Notification) {
	d.mu.Lock()
	var targets []*client
	for c := range d.conns {
		if to(c) {
			targets = append(targets, c)
		}
	}
	d.mu.Unlock()
	for _, c := range targets {
		c.write(notificationMsg(n))
	}
}

// DropAll closes every connection without a close handshake.
func (d *Daemon) DropAll() {
	d.mu.Lock()
	conns := make([]*client, 0, len(d.conns))
	for c := range d.conns {
		conns = append(conns, c)
	}
	d.mu.Unlock()
	for _, c := range conns {
		c.cancel()
		_ = c.ws.CloseNow() //nolint:errcheck // dropping on purpose
	}
}

// Requests returns every request and notification received so far, in
// arrival order.
func (d *Daemon) Requests() []Request {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.requests)
}

// ServeControl starts the control socket and returns its path: POST
// /broadcast and POST /subscribers/<thread> with a JSON Notification body
// push it like Broadcast and ToSubscribers; POST /loaded/<thread> adds the
// thread to thread/loaded/list (as a Codex UI opening it).
func (d *Daemon) ServeControl() string {
	d.t.Helper()
	socket := filepath.Join(d.dir, "c.sock")
	mux := http.NewServeMux()
	mux.HandleFunc("POST /broadcast", func(w http.ResponseWriter, r *http.Request) {
		if n, ok := readNotification(w, r); ok {
			d.Broadcast(n.Method, n.Params)
		}
	})
	mux.HandleFunc("POST /subscribers/{thread}", func(w http.ResponseWriter, r *http.Request) {
		if n, ok := readNotification(w, r); ok {
			d.ToSubscribers(r.PathValue("thread"), n.Method, n.Params)
		}
	})
	mux.HandleFunc("POST /loaded/{thread}", func(_ http.ResponseWriter, r *http.Request) {
		d.mu.Lock()
		if id := r.PathValue("thread"); !slices.Contains(d.loaded, id) {
			d.loaded = append(d.loaded, id)
		}
		d.mu.Unlock()
	})
	srv := d.serve(socket, mux)
	d.t.Cleanup(func() { _ = srv.Close() })
	return socket
}

func readNotification(w http.ResponseWriter, r *http.Request) (Notification, bool) {
	var n struct {
		Method string          `json:"method"`
		Params json.RawMessage `json:"params"`
	}
	body, err := io.ReadAll(r.Body)
	if err == nil {
		err = json.Unmarshal(body, &n)
	}
	if err != nil || n.Method == "" {
		http.Error(w, "want a JSON notification with a method", http.StatusBadRequest)
		return Notification{}, false
	}
	return Notification{Method: n.Method, Params: n.Params}, true
}

func (d *Daemon) serveRPC(w http.ResponseWriter, r *http.Request) {
	ws, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	ws.SetReadLimit(-1)
	ctx, cancel := context.WithCancel(context.Background())
	c := &client{ws: ws, ctx: ctx, cancel: cancel, subs: map[string]bool{}}
	d.mu.Lock()
	d.conns[c] = true
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		delete(d.conns, c)
		d.mu.Unlock()
		cancel()
		_ = ws.CloseNow() //nolint:errcheck // the connection is over
	}()
	for {
		_, data, err := ws.Read(ctx)
		if err != nil {
			return
		}
		var m struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if json.Unmarshal(data, &m) != nil || m.Method == "" {
			continue
		}
		d.mu.Lock()
		d.requests = append(d.requests, Request{Method: m.Method, Params: m.Params})
		hook := d.hooks[m.Method]
		d.mu.Unlock()
		if len(m.ID) == 0 { // a notification (initialized): no reply
			continue
		}
		result, rerr := d.answer(c, m.Method, m.Params)
		if hook != nil && rerr == nil {
			for _, n := range hook(m.Params) {
				c.write(notificationMsg(n))
			}
		}
		reply := map[string]any{"jsonrpc": "2.0", "id": m.ID}
		if rerr != nil {
			reply["error"] = rerr
		} else {
			reply["result"] = result
		}
		c.write(reply)
	}
}

// replyError is a JSON-RPC error object.
type replyError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func noRollout(id string) *replyError {
	return &replyError{Code: codeInvalidRequest, Message: "no rollout found for thread id " + id}
}

func notLoaded(id string) *replyError {
	return &replyError{Code: codeInvalidRequest, Message: "thread not loaded: " + id}
}

// idPattern is a thread ID the daemon accepts.
var idPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// sourceKinds are ThreadSourceKind's values.
var sourceKinds = []string{
	"cli", "vscode", "exec", "appServer", "subAgent", "subAgentReview",
	"subAgentCompact", "subAgentThreadSpawn", "subAgentOther", "unknown",
}

// threadMethods take a threadId.
var threadMethods = []string{"thread/read", "thread/resume", "thread/unsubscribe", "thread/turns/list"}

// answer is the reply to one request.
func (d *Daemon) answer(c *client, method string, raw json.RawMessage) (any, *replyError) {
	var p struct {
		ThreadID    string          `json:"threadId"`
		Cursor      *string         `json:"cursor"`
		Limit       int             `json:"limit"`
		CWD         json.RawMessage `json:"cwd"` // a string or a list
		SourceKinds []string        `json:"sourceKinds"`
	}
	if len(raw) > 0 && json.Unmarshal(raw, &p) != nil {
		return nil, &replyError{Code: codeInvalidParams, Message: "invalid params for " + method}
	}
	if slices.Contains(threadMethods, method) && !idPattern.MatchString(p.ThreadID) {
		return nil, &replyError{Code: codeInvalidRequest, Message: "invalid thread id: " + p.ThreadID}
	}
	for _, k := range p.SourceKinds {
		if !slices.Contains(sourceKinds, k) {
			return nil, &replyError{Code: codeInvalidParams, Message: "unknown variant `" + k + "` in sourceKinds"}
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	switch method {
	case "initialize":
		return map[string]any{}, nil
	case "thread/loaded/list":
		ids, next := page(d.loaded, p.Cursor, d.pageSize)
		return map[string]any{fieldData: ids, fieldNextCursor: next}, nil
	case "thread/read":
		th, err := d.thread(p.ThreadID)
		if err != nil {
			return nil, err
		}
		return map[string]any{"thread": th, "readState": nil}, nil
	case "thread/resume":
		th, err := d.thread(p.ThreadID)
		if err != nil {
			if err.Message == notLoaded(p.ThreadID).Message { // resume says it differently
				err = noRollout(p.ThreadID)
			}
			return nil, err
		}
		if d.unresumable[p.ThreadID] {
			return nil, noRollout(p.ThreadID)
		}
		c.subs[p.ThreadID] = true
		if !slices.Contains(d.loaded, p.ThreadID) {
			d.loaded = append(d.loaded, p.ThreadID)
		}
		return map[string]any{"thread": th, "model": th.Model}, nil
	case "thread/unsubscribe":
		if !c.subs[p.ThreadID] {
			return map[string]any{"status": "notSubscribed"}, nil
		}
		delete(c.subs, p.ThreadID)
		return map[string]any{"status": "unsubscribed"}, nil
	case "thread/list":
		var cwds []string
		var one string
		switch {
		case len(p.CWD) == 0 || string(p.CWD) == "null":
		case json.Unmarshal(p.CWD, &one) == nil:
			cwds = []string{one}
		case json.Unmarshal(p.CWD, &cwds) != nil:
			return nil, &replyError{Code: codeInvalidParams, Message: "invalid cwd"}
		}
		threads, next := page(d.list(cwds, p.SourceKinds), p.Cursor, p.Limit)
		return map[string]any{fieldData: threads, fieldNextCursor: next}, nil
	case "thread/turns/list":
		if _, err := d.thread(p.ThreadID); err != nil {
			return nil, err
		}
		turns, next := page(d.history[p.ThreadID], p.Cursor, p.Limit)
		if turns == nil {
			turns = []json.RawMessage{}
		}
		return map[string]any{fieldData: turns, fieldNextCursor: next, "backwardsCursor": nil}, nil
	}
	return nil, &replyError{Code: codeNoMethod, Message: "unknown method " + method}
}

// thread is a known, readable thread (d.mu held).
func (d *Daemon) thread(id string) (Thread, *replyError) {
	th, ok := d.threads[id]
	if !ok {
		return Thread{}, notLoaded(id)
	}
	if d.unreadable[id] {
		return Thread{}, noRollout(id)
	}
	return th, nil
}

// list is thread/list's answer (d.mu held): threads whose cwd is exactly
// one of cwds (any for none).
func (d *Daemon) list(cwds, kinds []string) []Thread {
	out := []Thread{}
	for _, th := range d.listed {
		if len(cwds) > 0 && !slices.Contains(cwds, th.CWD) {
			continue
		}
		if kinds != nil && !slices.Contains(kinds, sourceKind(th.Source)) {
			continue
		}
		out = append(out, th)
	}
	slices.SortStableFunc(out, func(a, b Thread) int { return int(b.UpdatedAt - a.UpdatedAt) })
	return out
}

// sourceKind is a source's thread/list kind: a string source is its own
// kind; an object with a subAgent key is "subAgent", any other object
// ({"custom": …}) "unknown".
func sourceKind(src json.RawMessage) string {
	var s string
	if json.Unmarshal(src, &s) == nil {
		return s
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(src, &obj) == nil {
		if _, ok := obj["subAgent"]; ok {
			return "subAgent"
		}
	}
	return "unknown"
}

// page returns one page of all from cursor (an index), and the next cursor
// (nil at the end). size 0 means everything.
func page[T any](all []T, cursor *string, size int) ([]T, *string) {
	start := 0
	if cursor != nil {
		if n, err := strconv.Atoi(*cursor); err == nil {
			start = n
		}
	}
	start = min(max(start, 0), len(all))
	end := len(all)
	if size > 0 {
		end = min(start+size, len(all))
	}
	if end == len(all) {
		return slices.Clone(all[start:end]), nil
	}
	next := strconv.Itoa(end)
	return slices.Clone(all[start:end]), &next
}

func notificationMsg(n Notification) map[string]any {
	m := map[string]any{"jsonrpc": "2.0", "method": n.Method, "emittedAtMs": time.Now().UnixMilli()}
	if n.Params != nil {
		m["params"] = n.Params
	}
	return m
}

// write sends one message; a closed connection drops it.
func (c *client) write(v any) {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err) // test data that doesn't encode is a bug in the test
	}
	ctx, cancel := context.WithTimeout(c.ctx, 10*time.Second)
	defer cancel()
	if err := c.ws.Write(ctx, websocket.MessageText, b); err != nil && !errors.Is(err, context.Canceled) {
		_ = c.ws.CloseNow() //nolint:errcheck // a failed write ends the connection
	}
}
