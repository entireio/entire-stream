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
	// Stderr, if set, returns the end of the agent's stderr, included when
	// a failure is mirrored.
	Stderr func() string
}

// Chat is a terminal chat with one ACP agent session. It implements
// acpclient.Handler.
type Chat struct {
	opts   Options
	r      *renderer
	mirror *mirror           // nil when mirroring is disabled
	lines  chan string       // the only consumer of In; closed at EOF
	remote chan remotePrompt // prompts other participants sent via the debug server

	askMu sync.Mutex // one --ask permission prompt at a time

	mu        sync.Mutex
	ctx       context.Context
	conn      *acpclient.Conn
	sessionID string
	turnState *turnState // non-nil while a prompt is running
	exitOnce  sync.Once  // the agent's exit is reported once
}

// turnState is the cancellation state of one prompt turn.
type turnState struct {
	cancelled chan struct{} // closed by Cancel
	once      sync.Once
}

// New returns a Chat and starts the single goroutine that reads o.In.
func New(o Options) *Chat {
	c := &Chat{opts: o, r: newRenderer(o.Out), lines: make(chan string), remote: make(chan remotePrompt, 16)}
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

	initParams := map[string]any{
		"protocolVersion":    1,
		"clientCapabilities": map[string]any{},
		"clientInfo":         map[string]any{"name": "acp-chat", "version": "0"},
	}
	var init json.RawMessage
	if err := conn.Call(ctx, "initialize", initParams, &init); err != nil {
		c.mirror.agentError("initialize", err, c.stderr())
		return fmt.Errorf("agent initialize: %w", err)
	}
	sessionMethod := "session/new"
	sessionParams := map[string]any{"cwd": cwd, "mcpServers": []any{}}
	var newRes json.RawMessage
	if err := conn.Call(ctx, sessionMethod, sessionParams, &newRes); err != nil {
		c.mirror.agentError(sessionMethod, err, c.stderr())
		return fmt.Errorf("agent %s: %w", sessionMethod, err)
	}
	var sess struct {
		SessionID string `json:"sessionId"`
	}
	_ = json.Unmarshal(newRes, &sess)
	c.mu.Lock()
	c.sessionID = sess.SessionID
	c.mu.Unlock()
	// The agent's own answers (name, capabilities, modes, models) never appear
	// in its update stream, so mirror them before anything else.
	c.mirror.event(sess.SessionID, "agent", map[string]any{
		"initialize": init, "initializeParams": initParams,
		"session": newRes, "sessionMethod": sessionMethod, "sessionParams": sessionParams,
	})
	var info struct {
		AgentInfo struct {
			Name    string `json:"name"`
			Version string `json:"version"`
		} `json:"agentInfo"`
	}
	if json.Unmarshal(init, &info) == nil && info.AgentInfo.Name != "" {
		c.r.line(strings.TrimSpace(fmt.Sprintf("acp-chat: agent %s %s", info.AgentInfo.Name, info.AgentInfo.Version)))
	}
	c.r.line(fmt.Sprintf("acp-chat: session %s (cwd %s)", sess.SessionID, cwd))
	// Open the session stream so prompts sent from elsewhere (the browser
	// view) are relayed here and run on the agent like typed ones.
	c.mirror.listen(sess.SessionID, c.remote)
	c.r.line("acp-chat: type a prompt, /quit to exit")

	for {
		c.r.prompt("you: ")
		var line string
		select {
		case l, ok := <-c.lines:
			c.r.inputDone()
			if !ok {
				c.r.line("")
				return nil
			}
			line = l
		case rp := <-c.remote:
			if err := c.remoteTurn(ctx, conn, sess.SessionID, rp); err != nil {
				return err
			}
			continue
		case <-ctx.Done():
			return ctx.Err()
		case <-conn.Done():
			return c.agentGone(sess.SessionID, conn)
		}
		switch strings.TrimSpace(line) {
		case "":
			continue
		case "/quit":
			return nil
		}
		c.mirror.userMessage(sess.SessionID, line)
		prompt := []any{map[string]any{"type": "text", "text": line}}
		if err := c.turn(ctx, conn, sess.SessionID, prompt, nil); err != nil {
			return err
		}
	}
}

// remoteTurn runs a prompt another participant sent (relayed by the debug
// server) and answers it under the relay id. The server already recorded
// the prompt, so it is not mirrored again.
func (c *Chat) remoteTurn(ctx context.Context, conn *acpclient.Conn, sid string, rp remotePrompt) error {
	var p struct {
		Prompt []json.RawMessage `json:"prompt"`
		Meta   struct {
			Entire struct {
				From string `json:"from"`
			} `json:"entire"`
		} `json:"_meta"`
	}
	_ = json.Unmarshal(rp.Params, &p)
	var texts []string
	for _, b := range p.Prompt {
		var t struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if json.Unmarshal(b, &t) == nil && t.Type == "text" {
			texts = append(texts, t.Text)
		} else {
			texts = append(texts, "<"+t.Type+">")
		}
	}
	from := p.Meta.Entire.From
	if from == "" {
		from = "another participant"
	}
	c.r.breakPrompt()
	c.r.line(fmt.Sprintf("%s: %s", from, strings.Join(texts, " ")))
	return c.turn(ctx, conn, sid, p.Prompt, rp.ID)
}

// turn sends one prompt to the agent and reports how it ended. replyID is
// the relay id of a prompt from another participant, nil for a typed one.
func (c *Chat) turn(ctx context.Context, conn *acpclient.Conn, sid string, prompt any, replyID json.RawMessage) error {
	ts := &turnState{cancelled: make(chan struct{})}
	c.mu.Lock()
	c.turnState = ts
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.turnState = nil
		c.mu.Unlock()
	}()

	var raw json.RawMessage
	err := conn.Call(ctx, "session/prompt", map[string]any{
		"sessionId": sid,
		"prompt":    prompt,
	}, &raw)
	var res struct {
		StopReason string `json:"stopReason"`
	}
	_ = json.Unmarshal(raw, &res)
	end := map[string]any{}
	var rpcErr *acpclient.RPCError
	switch {
	case ctx.Err() != nil:
		_ = conn.Notify("session/cancel", map[string]any{"sessionId": sid})
		c.mirror.turnEnd(sid, replyID, map[string]any{"stopReason": "cancelled"})
		return ctx.Err()
	case errors.As(err, &rpcErr):
		c.r.line(fmt.Sprintf("  ! prompt failed: %v", rpcErr))
		res.StopReason = "error"
		end["error"] = rpcErr
	case err != nil:
		// The agent went away mid-turn: end the turn, so viewers do not
		// show it as still running, and report the exit.
		c.mirror.turnEnd(sid, replyID, map[string]any{"stopReason": "error", "error": map[string]any{"message": err.Error()}})
		if gone := conn.Done(); gone != nil {
			select {
			case <-gone:
				return c.agentGone(sid, conn)
			default:
			}
		}
		return fmt.Errorf("session/prompt: %w", err)
	default:
		// Keep anything else the agent returned (usage, _meta).
		end["response"] = raw
	}
	end["stopReason"] = res.StopReason
	c.mirror.turnEnd(sid, replyID, end)
	c.r.line(fmt.Sprintf("  ◆ %s — waiting for input", res.StopReason))
	return nil
}

// agentGone reports the agent's exit (once) and returns Run's error.
func (c *Chat) agentGone(sid string, conn *acpclient.Conn) error {
	err := fmt.Errorf("agent connection closed: %w", conn.Err())
	c.exitOnce.Do(func() {
		c.mirror.event(sid, "agentExit", map[string]any{"error": err.Error(), "stderr": c.stderr()})
	})
	return err
}

func (c *Chat) stderr() string {
	if c.opts.Stderr == nil {
		return ""
	}
	return c.opts.Stderr()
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
	c.mirror.event(sid, "cancel", map[string]any{"by": c.opts.Handle})
}

// Close ends the mirror connection. Call it after the agent process exited.
func (c *Chat) Close(ctx context.Context) error {
	return c.mirror.close(ctx)
}

// Notification implements acpclient.Handler. Updates are mirrored
// synchronously, so the debug server sees them in agent order.
func (c *Chat) Notification(method string, params json.RawMessage) {
	if method != "session/update" {
		// Not a session/update (e.g. an extension notification): forward
		// it as it is, so nothing the agent says is lost.
		c.mirror.agentMessage(method, params, nil)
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
		return c.mirroredPermission(params), nil
	}
	rpcErr := &acpclient.RPCError{Code: -32601, Message: "not supported by acp-chat"}
	c.mirror.agentMessage(method, params, rpcErr)
	return nil, rpcErr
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

// permRequest is the part of session/request_permission params acp-chat reads.
type permRequest struct {
	SessionID string          `json:"sessionId"`
	ToolCall  json.RawMessage `json:"toolCall"`
	Options   []permOption    `json:"options"`
}

// mirroredPermission answers a permission request and mirrors the request
// and the decision (what was chosen, and whether acp-chat or the user chose).
func (c *Chat) mirroredPermission(params json.RawMessage) any {
	var p permRequest
	_ = json.Unmarshal(params, &p)
	var tc struct {
		ToolCallID string `json:"toolCallId"`
	}
	_ = json.Unmarshal(p.ToolCall, &tc)
	c.mirror.event(p.SessionID, "permission", map[string]any{"state": "pending", "toolCall": p.ToolCall, "options": p.Options})
	// With --ask, others in the session (the browser view) may answer too.
	var remote <-chan json.RawMessage
	if c.opts.Ask && len(p.Options) > 0 {
		var done func()
		remote, done = c.mirror.offerPermission(p.SessionID, params)
		defer done()
	}

	result, by := c.permission(p, remote)
	ev := map[string]any{"toolCallId": tc.ToolCallID, "by": by, "state": "cancelled"}
	if id := dig(result, "outcome", "optionId"); id != "" {
		ev["state"], ev["optionId"] = "selected", id
		for _, o := range p.Options {
			if o.ID == id {
				ev["name"], ev["kind"] = o.Name, o.Kind
			}
		}
	}
	c.mirror.event(p.SessionID, "permission", ev)
	return result
}

// remoteDecision reads another participant's answer to an offered
// permission request: the outcome (only options the agent offered count),
// who answered, and a label for the terminal.
func remoteDecision(p permRequest, msg json.RawMessage) (result map[string]any, who, label string, ok bool) {
	var r struct {
		Result struct {
			Outcome struct {
				Outcome  string `json:"outcome"`
				OptionID string `json:"optionId"`
			} `json:"outcome"`
			Meta struct {
				Entire struct {
					From string `json:"from"`
				} `json:"entire"`
			} `json:"_meta"`
		} `json:"result"`
	}
	if json.Unmarshal(msg, &r) != nil {
		return nil, "", "", false
	}
	who = r.Result.Meta.Entire.From
	if who == "" {
		who = "another participant"
	}
	switch r.Result.Outcome.Outcome {
	case "cancelled":
		return cancelledOutcome(), who, "cancelled", true
	case "selected":
		for _, o := range p.Options {
			if o.ID == r.Result.Outcome.OptionID {
				return selected(o.ID), who, o.Name, true
			}
		}
	}
	return nil, "", "", false
}

// dig returns the string at the end of a chain of nested maps, or "".
func dig(v any, keys ...string) string {
	for _, k := range keys {
		m, ok := v.(map[string]any)
		if !ok {
			return ""
		}
		v = m[k]
	}
	s, _ := v.(string)
	return s
}

// permission decides a permission request and reports who decided: "auto"
// (no --ask), "user" (typed answer), "cancel" (cancelled turn, closed input
// or connection, or an unusable request), or the identity label of another
// participant whose answer arrived on remote first.
func (c *Chat) permission(p permRequest, remote <-chan json.RawMessage) (result map[string]any, by string) {
	if len(p.Options) == 0 {
		return cancelledOutcome(), "cancel"
	}
	var tc struct {
		Title string `json:"title"`
	}
	_ = json.Unmarshal(p.ToolCall, &tc)
	title := tc.Title
	if !c.opts.Ask {
		o, ok := pick(p.Options, "allow_once")
		if !ok {
			o = p.Options[0]
		}
		c.r.line(fmt.Sprintf("  ? permission for %q → auto-approved (%s)", title, o.Name))
		return selected(o.ID), "auto"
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
	if remote != nil {
		c.r.line("    (or answer in the browser view)")
	}
	for {
		// A cancelled turn wins over any typed-ahead input.
		select {
		case <-cancelled:
			return cancelledOutcome(), "cancel"
		default:
		}
		c.r.prompt("  allow? [y/n]: ")
		select {
		case <-cancelled:
			c.r.line("")
			return cancelledOutcome(), "cancel"
		case <-ctxDone:
			return cancelledOutcome(), "cancel"
		case <-connDone:
			return cancelledOutcome(), "cancel"
		case msg := <-remote:
			if res, who, label, ok := remoteDecision(p, msg); ok {
				c.r.breakPrompt()
				c.r.line(fmt.Sprintf("  ✓ answered by %s: %s", who, label))
				return res, who
			}
			c.r.breakPrompt()
			c.r.line("  ! unusable answer from the browser view; answer here")
			remote = nil
		case l, ok := <-c.lines:
			if !ok {
				return cancelledOutcome(), "cancel"
			}
			switch strings.ToLower(strings.TrimSpace(l)) {
			case "y", "yes":
				o, ok := pick(p.Options, "allow_once", "allow_always")
				if !ok {
					o = p.Options[0]
				}
				return selected(o.ID), "user"
			case "n", "no":
				if o, ok := pick(p.Options, "reject_once", "reject_always"); ok {
					return selected(o.ID), "user"
				}
				return cancelledOutcome(), "user"
			default:
				c.r.line(fmt.Sprintf("  answer y or n (got %q)", l))
			}
		}
	}
}
