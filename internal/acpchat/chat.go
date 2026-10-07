package acpchat

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"

	"github.com/entireio/entire-stream/internal/acpclient"
)

// Options configures a Chat.
type Options struct {
	In     io.Reader // prompts (and --ask answers), one per line
	Out    io.Writer // rendered conversation
	Server string    // debug server /acp URL; "" disables mirroring
	Cwd    string    // working dir for session/new; made absolute with filepath.Abs
	Handle string    // identity shown by the debug server
	Ask    bool      // confirm permissions on In instead of auto-approving
}

// Chat is a terminal chat with one ACP agent session. It implements
// acpclient.Handler.
type Chat struct {
	opts   Options
	r      *renderer
	mirror *mirror     // nil when mirroring is disabled
	lines  chan string // the only consumer of In; closed at EOF

	askMu sync.Mutex // one --ask permission prompt at a time

	mu        sync.Mutex
	ctx       context.Context
	conn      *acpclient.Conn
	sessionID string
	turnState *turnState // non-nil while a prompt is running
}

// turnState is the cancellation state of one prompt turn.
type turnState struct {
	cancelled chan struct{} // closed by Cancel
	once      sync.Once
}

// New returns a Chat and starts the single goroutine that reads o.In.
func New(o Options) *Chat {
	c := &Chat{opts: o, r: newRenderer(o.Out), lines: make(chan string)}
	if o.Server != "" {
		c.mirror = newMirror(o.Server, o.Handle, c.r.line)
	}
	go c.readInput(o.In)
	return c
}

func (c *Chat) readInput(in io.Reader) {
	defer close(c.lines)
	if in == nil {
		return
	}
	br := bufio.NewReader(in)
	for {
		s, err := br.ReadString('\n')
		if s != "" || err == nil {
			c.lines <- strings.TrimRight(s, "\r\n")
		}
		if err != nil {
			return
		}
	}
}

// Run performs the mirror and agent handshakes, then reads prompts until
// /quit or EOF (nil), a failed agent connection, or ctx ends.
func (c *Chat) Run(ctx context.Context, conn *acpclient.Conn) error {
	cwd, err := filepath.Abs(c.opts.Cwd)
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.conn, c.ctx = conn, ctx
	c.mu.Unlock()
	if c.mirror != nil {
		c.mirror.init(ctx)
	}

	var init struct{}
	if err := conn.Call(ctx, "initialize", map[string]any{
		"protocolVersion":    1,
		"clientCapabilities": map[string]any{},
		"clientInfo":         map[string]any{"name": "acp-chat", "version": "0"},
	}, &init); err != nil {
		return fmt.Errorf("agent initialize: %w", err)
	}
	var sess struct {
		SessionID string `json:"sessionId"`
	}
	if err := conn.Call(ctx, "session/new", map[string]any{"cwd": cwd, "mcpServers": []any{}}, &sess); err != nil {
		return fmt.Errorf("agent session/new: %w", err)
	}
	c.mu.Lock()
	c.sessionID = sess.SessionID
	c.mu.Unlock()
	c.r.line(fmt.Sprintf("acp-chat: session %s (cwd %s)", sess.SessionID, cwd))
	c.r.line("acp-chat: type a prompt, /quit to exit")

	for {
		c.r.prompt("you: ")
		var line string
		select {
		case l, ok := <-c.lines:
			if !ok {
				c.r.line("")
				return nil
			}
			line = l
		case <-ctx.Done():
			return ctx.Err()
		case <-conn.Done():
			return fmt.Errorf("agent connection closed: %w", conn.Err())
		}
		switch strings.TrimSpace(line) {
		case "":
			continue
		case "/quit":
			return nil
		}
		if err := c.turn(ctx, conn, sess.SessionID, line); err != nil {
			return err
		}
	}
}

// turn mirrors and sends one prompt and reports how it ended.
func (c *Chat) turn(ctx context.Context, conn *acpclient.Conn, sid, text string) error {
	ts := &turnState{cancelled: make(chan struct{})}
	c.mu.Lock()
	c.turnState = ts
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.turnState = nil
		c.mu.Unlock()
	}()

	c.mirror.userMessage(sid, text)
	var res struct {
		StopReason string `json:"stopReason"`
	}
	err := conn.Call(ctx, "session/prompt", map[string]any{
		"sessionId": sid,
		"prompt":    []any{map[string]any{"type": "text", "text": text}},
	}, &res)
	var rpcErr *acpclient.RPCError
	switch {
	case ctx.Err() != nil:
		_ = conn.Notify("session/cancel", map[string]any{"sessionId": sid})
		c.mirror.turnEnd(sid, "cancelled")
		return ctx.Err()
	case errors.As(err, &rpcErr):
		c.r.line(fmt.Sprintf("  ! prompt failed: %v", rpcErr))
		res.StopReason = "error"
	case err != nil:
		return fmt.Errorf("session/prompt: %w", err)
	}
	c.mirror.turnEnd(sid, res.StopReason)
	c.r.line(fmt.Sprintf("  ◆ %s — waiting for input", res.StopReason))
	return nil
}

// Cancel cancels the running prompt, if any: it sends session/cancel and
// answers pending --ask permission requests with "cancelled".
func (c *Chat) Cancel() {
	c.mu.Lock()
	ts, conn, sid := c.turnState, c.conn, c.sessionID
	c.mu.Unlock()
	if ts == nil || conn == nil {
		return
	}
	ts.once.Do(func() { close(ts.cancelled) })
	_ = conn.Notify("session/cancel", map[string]any{"sessionId": sid})
}

// Close ends the mirror connection. Call it after the agent process exited.
func (c *Chat) Close(ctx context.Context) error {
	return c.mirror.close(ctx)
}

// Notification implements acpclient.Handler. Updates are mirrored
// synchronously, so the debug server sees them in agent order.
func (c *Chat) Notification(method string, params json.RawMessage) {
	if method != "session/update" {
		return
	}
	var p struct {
		SessionID string `json:"sessionId"`
		updateParams
	}
	// Render what we understand; mirror every update regardless, since the
	// debug server's job is to see exactly what the agent sent.
	if json.Unmarshal(params, &p) == nil {
		c.r.update(p.updateParams)
	} else {
		var sid struct {
			SessionID string `json:"sessionId"`
		}
		_ = json.Unmarshal(params, &sid)
		p.SessionID = sid.SessionID
	}
	c.mirror.update(p.SessionID, params)
}

// Request implements acpclient.Handler.
func (c *Chat) Request(method string, params json.RawMessage) (any, *acpclient.RPCError) {
	if method == "session/request_permission" {
		return c.permission(params), nil
	}
	return nil, &acpclient.RPCError{Code: -32601, Message: "not supported by acp-chat"}
}

type permOption struct {
	ID   string `json:"optionId"`
	Name string `json:"name"`
	Kind string `json:"kind"`
}

func selected(id string) map[string]any {
	return map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": id}}
}

func cancelledOutcome() map[string]any {
	return map[string]any{"outcome": map[string]any{"outcome": "cancelled"}}
}

// pick returns the first option whose kind is in kinds, trying kinds in order.
func pick(opts []permOption, kinds ...string) (permOption, bool) {
	for _, k := range kinds {
		for _, o := range opts {
			if o.Kind == k {
				return o, true
			}
		}
	}
	return permOption{}, false
}

func (c *Chat) permission(params json.RawMessage) any {
	var p struct {
		ToolCall struct {
			Title string `json:"title"`
		} `json:"toolCall"`
		Options []permOption `json:"options"`
	}
	if json.Unmarshal(params, &p) != nil || len(p.Options) == 0 {
		return cancelledOutcome()
	}
	title := p.ToolCall.Title
	if !c.opts.Ask {
		o, ok := pick(p.Options, "allow_once")
		if !ok {
			o = p.Options[0]
		}
		c.r.line(fmt.Sprintf("  ? permission for %q → auto-approved (%s)", title, o.Name))
		return selected(o.ID)
	}

	c.askMu.Lock()
	defer c.askMu.Unlock()
	c.mu.Lock()
	var cancelled <-chan struct{} // nil (never fires) when no turn is running
	if c.turnState != nil {
		cancelled = c.turnState.cancelled
	}
	var ctxDone, connDone <-chan struct{}
	if c.ctx != nil {
		ctxDone = c.ctx.Done()
	}
	if c.conn != nil {
		connDone = c.conn.Done()
	}
	c.mu.Unlock()

	c.r.line(fmt.Sprintf("  ? permission for %q", title))
	for _, o := range p.Options {
		c.r.line(fmt.Sprintf("    - %s (%s)", o.Name, o.Kind))
	}
	for {
		// A cancelled turn wins over any typed-ahead input.
		select {
		case <-cancelled:
			return cancelledOutcome()
		default:
		}
		c.r.prompt("  allow? [y/n]: ")
		select {
		case <-cancelled:
			c.r.line("")
			return cancelledOutcome()
		case <-ctxDone:
			return cancelledOutcome()
		case <-connDone:
			return cancelledOutcome()
		case l, ok := <-c.lines:
			if !ok {
				return cancelledOutcome()
			}
			switch strings.ToLower(strings.TrimSpace(l)) {
			case "y", "yes":
				o, ok := pick(p.Options, "allow_once", "allow_always")
				if !ok {
					o = p.Options[0]
				}
				return selected(o.ID)
			case "n", "no":
				if o, ok := pick(p.Options, "reject_once", "reject_always"); ok {
					return selected(o.ID)
				}
				return cancelledOutcome()
			default:
				c.r.line(fmt.Sprintf("  answer y or n (got %q)", l))
			}
		}
	}
}
