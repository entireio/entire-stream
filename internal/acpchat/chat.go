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

	mu        sync.Mutex
	conn      *acpclient.Conn
	sessionID string
	prompting bool
	cancelled chan struct{} // closed by Cancel; fresh per turn
	cancelOne sync.Once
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
	c.conn = conn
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
	c.mirror.userMessage(sid, text)
	c.mu.Lock()
	c.prompting = true
	c.cancelled = make(chan struct{})
	c.cancelOne = sync.Once{}
	c.mu.Unlock()
	var res struct {
		StopReason string `json:"stopReason"`
	}
	err := conn.Call(ctx, "session/prompt", map[string]any{
		"sessionId": sid,
		"prompt":    []any{map[string]any{"type": "text", "text": text}},
	}, &res)
	c.mu.Lock()
	c.prompting = false
	c.mu.Unlock()
	var rpcErr *acpclient.RPCError
	switch {
	case errors.As(err, &rpcErr):
		c.r.line(fmt.Sprintf("  ! prompt failed: %v", rpcErr))
		return nil
	case err != nil:
		return fmt.Errorf("session/prompt: %w", err)
	}
	c.mirror.turnEnd(sid, res.StopReason)
	c.r.line(fmt.Sprintf("  ◆ %s — waiting for input", res.StopReason))
	return nil
}

// Cancel cancels the running prompt, if any: it sends session/cancel and
// answers a pending --ask permission request with "cancelled".
func (c *Chat) Cancel() {
	c.mu.Lock()
	if !c.prompting {
		c.mu.Unlock()
		return
	}
	conn, sid, ch := c.conn, c.sessionID, c.cancelled
	c.cancelOne.Do(func() { close(ch) })
	c.mu.Unlock()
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
	if json.Unmarshal(params, &p) != nil {
		return
	}
	c.mirror.update(p.SessionID, params)
	c.r.update(p.updateParams)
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

	c.mu.Lock()
	cancelled := c.cancelled
	c.mu.Unlock()
	c.r.line(fmt.Sprintf("  ? permission for %q", title))
	for _, o := range p.Options {
		c.r.line(fmt.Sprintf("    - %s (%s)", o.Name, o.Kind))
	}
	for {
		c.r.prompt("  allow? [y/n]: ")
		select {
		case <-cancelled: // nil channel (no turn yet) never fires
			c.r.line("")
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
			}
		}
	}
}
