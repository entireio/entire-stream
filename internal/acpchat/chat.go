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
	"sync/atomic"
	"time"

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
	// Resume or Load, if set, opens that agent session (session/resume, or
	// session/load which replays its history) instead of a new one.
	Resume, Load string
	// Interactive is set when a person types on In (a terminal): a line
	// typed before a permission question appeared is then a prompt for
	// later, not its answer, and lines meant for a question someone else
	// answered are ignored. Piped input answers questions in order.
	Interactive bool
	// Auth, if set, is the auth method (an id from the agent's
	// authMethods) to log in with before opening the session. Without it,
	// acp-chat asks for one (at a terminal) when the agent says it needs a
	// login.
	Auth string
	// Settings are session settings to change once the session is open,
	// in order, as /set would (e.g. model to a specific model).
	Settings []Setting
	// AgentCommand names the agent's program; it labels an agent that
	// sends no agentInfo.
	AgentCommand string
}

// Setting is one session setting (config option id and value).
type Setting struct{ ID, Value string }

// Chat is a terminal chat with one ACP agent session. It implements
// acpclient.Handler.
type Chat struct {
	opts   Options
	r      *renderer
	mirror *mirror           // nil when mirroring is disabled
	lines  chan inputLine    // lines of In, stamped as read; closed at EOF
	remote chan remotePrompt // prompts other participants sent via the debug server

	askMu sync.Mutex // one --ask permission prompt at a time

	inSeq atomic.Uint64 // lines read from In so far
	// staleGrace is how long after another participant answered a question
	// a typed line is still taken as meant for that question, and ignored.
	staleGrace time.Duration

	mu        sync.Mutex
	ctx       context.Context
	conn      *acpclient.Conn
	sessionID string
	turnState *turnState // non-nil while a prompt is running
	exitOnce  sync.Once  // the agent's exit is reported once

	cwd         string            // absolute working directory
	agentInit   json.RawMessage   // the agent's initialize result
	initParams  map[string]any    // what acp-chat sent in initialize
	authMethods []authMethod      // from the initialize result
	authed      map[string]any    // the authenticate request (never its answer), once logged in
	config      []configOption    // the session's settings, as the agent last reported them
	listed      map[string]string // session id -> cwd, from the last /sessions
	replaying   bool              // a session/load is replaying history
	settingMode string            // a mode the user is setting (the agent confirms it)
	pending     []inputLine       // lines typed ahead of a permission question, for Run
	stale       staleWindow       // lines meant for a question someone else answered
}

// inputLine is a line of In with when it was read: seq counts lines (1 is
// the first), at is the time.
type inputLine struct {
	text string
	seq  uint64
	at   time.Time
}

// staleWindow covers lines typed for a permission question another
// participant answered first: read after the question was shown (seq >
// after) and no later than until.
type staleWindow struct {
	after uint64
	until time.Time
}

// defaultStaleGrace is staleGrace's default.
const defaultStaleGrace = time.Second

// turnState is the cancellation state of one prompt turn.
type turnState struct {
	cancelled chan struct{} // closed by Cancel
	once      sync.Once
}

// New returns a Chat and starts the single goroutine that reads o.In.
func New(o Options) *Chat {
	c := &Chat{opts: o, r: newRenderer(o.Out), lines: make(chan inputLine),
		remote: make(chan remotePrompt, 16), staleGrace: defaultStaleGrace}
	if o.Server != "" {
		c.mirror = newMirror(o.Server, o.Handle, c.r.line)
	}
	go c.readInput(o.In)
	return c
}

// readInput stamps each line of in as soon as it is read and queues it,
// however many wait, so a line's stamp says when it was typed, not when a
// consumer got to it.
func (c *Chat) readInput(in io.Reader) {
	read := make(chan inputLine)
	go c.queueLines(read)
	defer close(read)
	if in == nil {
		return
	}
	br := bufio.NewReader(in)
	for {
		s, err := br.ReadString('\n')
		if s != "" || err == nil {
			read <- inputLine{text: strings.TrimRight(s, "\r\n"), seq: c.inSeq.Add(1), at: time.Now()}
		}
		if err != nil {
			return
		}
	}
}

// queueLines hands lines from read to c.lines in order, holding any number
// meanwhile, so readInput never waits on a consumer.
func (c *Chat) queueLines(read <-chan inputLine) {
	defer close(c.lines)
	var buf []inputLine
	for read != nil || len(buf) > 0 {
		var out chan<- inputLine
		var next inputLine
		if len(buf) > 0 {
			out, next = c.lines, buf[0]
		}
		select {
		case l, ok := <-read:
			if !ok {
				read = nil
				continue
			}
			buf = append(buf, l)
		case out <- next:
			buf = buf[1:]
		}
	}
}

// popPending returns the oldest line typed ahead of a permission question.
func (c *Chat) popPending() (inputLine, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.pending) == 0 {
		return inputLine{}, false
	}
	l := c.pending[0]
	c.pending = c.pending[1:]
	return l, true
}

// dropStale reports whether l was meant for a permission question another
// participant already answered; such a line is ignored, with a note.
func (c *Chat) dropStale(l inputLine) bool {
	c.mu.Lock()
	w := c.stale
	c.mu.Unlock()
	if !c.opts.Interactive || w.until.IsZero() || l.seq <= w.after || l.at.After(w.until) {
		return false
	}
	if strings.TrimSpace(l.text) != "" {
		c.r.breakPrompt()
		c.r.line(fmt.Sprintf("  (ignored %q: already answered in the browser view)", l.text))
	}
	return true
}

// Run performs the mirror and agent handshakes, then reads prompts until
// /quit or EOF (nil), a failed agent connection, or ctx ends.
func (c *Chat) Run(ctx context.Context, conn *acpclient.Conn) error {
	cwd, err := filepath.Abs(c.opts.Cwd)
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.conn, c.ctx, c.cwd = conn, ctx, cwd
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
	c.mu.Lock()
	c.agentInit, c.initParams = init, initParams
	c.mu.Unlock()
	var info struct {
		AgentInfo struct {
			Name    string `json:"name"`
			Version string `json:"version"`
		} `json:"agentInfo"`
		AuthMethods []authMethod `json:"authMethods"`
	}
	_ = json.Unmarshal(init, &info)
	c.mu.Lock()
	c.authMethods = info.AuthMethods
	c.mu.Unlock()
	if info.AgentInfo.Name != "" {
		c.r.line(termSafe(strings.TrimSpace(fmt.Sprintf("acp-chat: agent %s %s", info.AgentInfo.Name, info.AgentInfo.Version))))
	} else if c.opts.AgentCommand != "" {
		c.r.line(termSafe(fmt.Sprintf("acp-chat: agent %s (it sent no agentInfo)", c.opts.AgentCommand)))
	}
	if c.opts.Auth != "" {
		if err := c.authenticate(ctx, conn, c.opts.Auth); err != nil {
			return err
		}
	}
	method, id := "session/new", ""
	switch {
	case c.opts.Load != "":
		method, id = "session/load", c.opts.Load
	case c.opts.Resume != "":
		method, id = "session/resume", c.opts.Resume
	}
	err = c.openSession(ctx, conn, method, id, cwd)
	if authRequired(err) && c.opts.Auth == "" {
		// The agent needs a login first (ACP auth_required): pick one of
		// its auth methods, log in, and try again.
		m, ok, cerr := c.chooseAuth(ctx)
		if cerr != nil {
			return cerr
		}
		if !ok {
			return err
		}
		if err := c.authenticate(ctx, conn, m); err != nil {
			return err
		}
		err = c.openSession(ctx, conn, method, id, cwd)
	}
	if err != nil {
		return err
	}
	for _, st := range c.opts.Settings {
		if err := c.setOption(ctx, conn, st.ID, st.Value); err != nil {
			return fmt.Errorf("setting %s: %w", st.ID, err)
		}
	}
	c.r.line("acp-chat: type a prompt, /help for commands, /quit to exit")

	for {
		line, ok, err := c.nextLine(ctx, conn)
		if err != nil || !ok {
			return err
		}
		switch strings.TrimSpace(line) {
		case "":
			continue
		case "/quit":
			return nil
		}
		if handled, err := c.command(ctx, conn, strings.TrimSpace(line)); err != nil {
			return err
		} else if handled {
			continue
		}
		sid := c.currentSession()
		c.mirror.userMessage(sid, line)
		prompt := []any{map[string]any{"type": "text", "text": line}}
		if err := c.turn(ctx, conn, sid, prompt, nil); err != nil {
			return err
		}
	}
}

// nextLine returns the next line the user typed, running prompts other
// participants send meanwhile. ok is false at the end of input. A line
// typed while the agent worked, set aside by a permission question, comes
// first.
func (c *Chat) nextLine(ctx context.Context, conn *acpclient.Conn) (line string, ok bool, err error) {
	for {
		if l, ok := c.popPending(); ok {
			c.r.line("you: " + l.text)
			return l.text, true, nil
		}
		c.r.prompt("you: ")
		select {
		case l, ok := <-c.lines:
			c.r.inputDone()
			if !ok {
				c.r.line("")
				return "", false, nil
			}
			if c.dropStale(l) {
				continue
			}
			return l.text, true, nil
		case rp := <-c.remote:
			if err := c.remoteTurn(ctx, conn, rp); err != nil {
				return "", false, err
			}
		case <-ctx.Done():
			return "", false, ctx.Err()
		case <-conn.Done():
			return "", false, c.agentGone(c.currentSession(), conn)
		}
	}
}

// remoteTurn runs a prompt another participant sent (relayed by the debug
// server) and answers it under the relay id. The server already recorded
// the prompt, so it is not mirrored again. A prompt for a session the chat
// has since switched away from is refused, not run on the current one.
func (c *Chat) remoteTurn(ctx context.Context, conn *acpclient.Conn, rp remotePrompt) error {
	var p struct {
		SessionID string            `json:"sessionId"`
		Prompt    []json.RawMessage `json:"prompt"`
		Meta      struct {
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
	from := termSafe(p.Meta.Entire.From)
	if from == "" {
		from = "another participant"
	}
	c.r.breakPrompt()
	sid := c.currentSession()
	if target := rp.SessionID; target != sid || (p.SessionID != "" && p.SessionID != sid) {
		if target == "" {
			target = p.SessionID
		}
		c.mirror.refusePrompt(target, rp.ID, -32002, "acp-chat switched to another session")
		c.r.line(fmt.Sprintf("  ! prompt from %s for session %s not run: this chat is on session %s now", from, termSafe(target), sid))
		return nil
	}
	c.r.line(fmt.Sprintf("%s: %s", from, termSafe(strings.Join(texts, " "))))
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
		c.noteUpdate(p.updateParams, params)
	} else {
		var sid struct {
			SessionID string `json:"sessionId"`
		}
		_ = json.Unmarshal(params, &sid)
		p.SessionID = sid.SessionID
	}
	c.mirror.update(p.SessionID, params)
}

// noteUpdate keeps settings current from the agent's own updates, and shows
// the user's side of a replayed history.
func (c *Chat) noteUpdate(p updateParams, params json.RawMessage) {
	switch p.Update.Kind {
	case "user_message_chunk":
		if c.isReplaying() {
			var t struct {
				Type string `json:"type"`
				Text string `json:"text"`
			}
			if json.Unmarshal(p.Update.Content, &t) == nil && t.Type == "text" {
				c.r.line("you: " + t.Text)
			}
		}
	case "config_option_update":
		var u struct {
			Update json.RawMessage `json:"update"`
		}
		_ = json.Unmarshal(params, &u)
		c.setConfig(u.Update)
	case "current_mode_update":
		var u struct {
			Update struct {
				CurrentModeID string `json:"currentModeId"`
			} `json:"update"`
		}
		if json.Unmarshal(params, &u) == nil && u.Update.CurrentModeID != "" {
			c.mu.Lock()
			confirming := c.settingMode == u.Update.CurrentModeID
			c.mu.Unlock()
			if !confirming { // a change the user just made is reported by setOption
				c.r.line("  ⚙ mode → " + termSafe(u.Update.CurrentModeID) + " (by the agent)")
			}
			c.mu.Lock()
			for i := range c.config {
				if c.config[i].ID == "mode" {
					c.config[i].CurrentValue, _ = json.Marshal(u.Update.CurrentModeID)
				}
			}
			c.mu.Unlock()
		}
	}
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

	// Lines read before the question is shown were not typed as its answer:
	// they go back to Run as prompts.
	shown := c.inSeq.Load()
	c.r.line(fmt.Sprintf("  ? permission for %q", title))
	for _, o := range p.Options {
		c.r.line(fmt.Sprintf("    - %s (%s)", o.Name, o.Kind))
	}
	if remote != nil {
		c.r.line("    (or answer in the browser view)")
	}
	ask := true
	for {
		// A cancelled turn wins over any typed-ahead input.
		select {
		case <-cancelled:
			return cancelledOutcome(), "cancel"
		default:
		}
		if ask {
			c.r.prompt("  allow? [y/n]: ")
		}
		ask = true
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
				// What the user types for this question from now on (until
				// they could see it was answered) is ignored.
				c.mu.Lock()
				c.stale = staleWindow{after: shown, until: time.Now().Add(c.staleGrace)}
				c.mu.Unlock()
				c.r.breakPrompt()
				c.r.line(fmt.Sprintf("  ✓ answered by %s: %s", termSafe(who), label))
				return res, who
			}
			c.r.breakPrompt()
			c.r.line("  ! unusable answer from the browser view; answer here")
			remote = nil
		case in, ok := <-c.lines:
			if !ok {
				return cancelledOutcome(), "cancel"
			}
			if c.dropStale(in) {
				continue
			}
			if c.opts.Interactive && in.seq <= shown {
				// Typed before the question appeared: a prompt for later.
				c.mu.Lock()
				c.pending = append(c.pending, in)
				c.mu.Unlock()
				ask = false
				continue
			}
			c.r.inputDone()
			l := in.text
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
