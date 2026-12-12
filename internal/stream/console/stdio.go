package console

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// maxCommandAgeMS is the oldest Stop or Allow/Deny command (by the server's
// clock) the bridge will apply. Older commands are reported expired
// (livestream.EventCommandExpired) and dropped.
const maxCommandAgeMS int64 = 30_000

const (
	permModeBypass = "bypassPermissions"
	decisionAllow  = "allow"
	decisionDeny   = "deny"
)

// StdioConfig configures RunStdio, the agent-neutral stdin/stdout NDJSON
// console bridge used by `entire stream attach --console`.
type StdioConfig struct {
	Client               *livestream.Client
	SessionID            string
	AgentName            string
	AgentVersion         string
	Machine              string
	ViewerURL            string
	RepoDir              string
	PermissionMode       string
	AllowedSlashCommands []string // fail-closed allowlist of leading "/" commands (e.g. "/compact")
	Report               func(string)
}

func isAllowedPageText(text string, allowed map[string]bool) bool {
	trimmed := strings.TrimSpace(text)
	if !strings.HasPrefix(trimmed, "/") {
		return true
	}
	cmd, _, _ := strings.Cut(trimmed, " ")
	return allowed[strings.ToLower(cmd)]
}

type stdioInMsg struct {
	Kind           string `json:"kind"`
	TurnID         string `json:"turn_id,omitempty"`
	PermissionMode string `json:"permission_mode,omitempty"`
	Reason         string `json:"reason,omitempty"`
	RequestID      string `json:"request_id,omitempty"`
	Tool           string `json:"tool,omitempty"`
	Summary        string `json:"summary,omitempty"`
	State          string `json:"state,omitempty"`
	Decision       string `json:"decision,omitempty"`
	AnsweredVia    string `json:"answered_via,omitempty"`
	Expired        string `json:"expired,omitempty"`
	Seq            int64  `json:"seq,omitempty"`
	Why            string `json:"why,omitempty"`
}

type stdioOutMsg struct {
	Kind      string `json:"kind"`
	SessionID string `json:"session_id,omitempty"`
	HostID    string `json:"host_id,omitempty"`
	URL       string `json:"url,omitempty"`
	Web       bool   `json:"web,omitempty"`
	Seq       int64  `json:"seq,omitempty"`
	Text      string `json:"text,omitempty"`
	TurnID    string `json:"turn_id,omitempty"`
	RequestID string `json:"request_id,omitempty"`
	Decision  string `json:"decision,omitempty"`
}

type stdioBridge struct {
	cfg          StdioConfig
	hostID       string
	agentInfo    *livestream.HostAgent
	allowedSlash map[string]bool
	report       func(string)
	out          io.Writer
	outMu        sync.Mutex
	queue        *callQueue
	cancel       context.CancelFunc

	stateMu        sync.Mutex
	phase          string
	turnID         *string
	permMode       string
	webOn          bool
	eventSeq       int64
	sentPrompt     map[int64]bool
	pendingPrompts map[int64]bool
	promptTurn     map[int64]string
	openPerms      map[string]bool
}

func hostRetryAfter(err error) time.Duration {
	if he, ok := errors.AsType[*livestream.HostError](err); ok {
		return he.RetryAfter
	}
	return 0
}

// registerHostWithWait retries RegisterHost briefly when entire-api reports
// no_live_session because the follower's first /events batch has not created
// the live session row yet.
func registerHostWithWait(ctx context.Context, client *livestream.Client, sessionID string, req livestream.HostRegister) (livestream.HostRegistration, error) {
	const maxWait = 15 * time.Second
	deadline := time.Now().Add(maxWait)
	for {
		reg, err := client.RegisterHost(ctx, sessionID, req)
		if err == nil {
			return reg, nil
		}
		he, ok := errors.AsType[*livestream.HostError](err)
		if !ok || he.Code != livestream.CodeNoLiveSession || time.Now().After(deadline) {
			return livestream.HostRegistration{}, fmt.Errorf("register host: %w", err)
		}
		select {
		case <-ctx.Done():
			return livestream.HostRegistration{}, fmt.Errorf("register host cancelled: %w", ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
}

type wallClock struct{}

func (wallClock) Now() time.Time                         { return time.Now() }
func (wallClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

// RunStdio connects a native agent plugin (speaking NDJSON on in/out) to
// entire-api's /api/v1 console host routes. It returns promptly when in
// reaches EOF, the plugin sends session.end, the page sends End, another host
// supersedes this one, or ctx is cancelled.
func RunStdio(ctx context.Context, cfg StdioConfig, in io.Reader, out io.Writer) error {
	if cfg.Client == nil || cfg.SessionID == "" {
		return errors.New("console stdio: client and session id are required")
	}
	machine := cfg.Machine
	if machine == "" {
		if h, err := os.Hostname(); err == nil {
			machine = h
		}
	}
	if machine == "" {
		machine = "local"
	}
	report := cfg.Report
	if report == nil {
		report = func(string) {}
	}
	if cfg.RepoDir != "" {
		if _, err := ConfigureRedaction(ctx, cfg.RepoDir, report); err != nil {
			return err
		}
	}

	hostID, err := livestream.NewID()
	if err != nil {
		return fmt.Errorf("console host id: %w", err)
	}
	initMode := cfg.PermissionMode
	if initMode == "" {
		initMode = "default"
	}
	initCtrl := &livestream.HostControl{On: true}
	if initMode == permModeBypass {
		initCtrl = &livestream.HostControl{On: false, Reason: livestream.ControlBypass}
	}

	agentInfo := &livestream.HostAgent{Name: cfg.AgentName, Version: cfg.AgentVersion}
	reg, err := registerHostWithWait(ctx, cfg.Client, cfg.SessionID, livestream.HostRegister{
		HostID:  hostID,
		Machine: machine,
		Agent:   agentInfo,
		Control: initCtrl,
	})
	if err != nil {
		return fmt.Errorf("register console stdio host: %w", err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var q *callQueue
	q = newCallQueue(
		wallClock{},
		cfg.Client.RetryDelay,
		livestream.Retryable,
		hostRetryAfter,
		func(what string, callErr error) {
			report("console " + what + ": " + callErr.Error())
			if he, ok := errors.AsType[*livestream.HostError](callErr); ok && he.Code == livestream.CodeHostSuperseded {
				q.stop()
				cancel()
			}
		},
		func(n int) {
			report(fmt.Sprintf("console dropped %d queued control events during outage", n))
		},
	)

	allowedSlash := make(map[string]bool, len(cfg.AllowedSlashCommands))
	for _, cmd := range cfg.AllowedSlashCommands {
		allowedSlash[strings.ToLower(strings.TrimSpace(cmd))] = true
	}

	b := &stdioBridge{
		cfg:            cfg,
		hostID:         hostID,
		agentInfo:      agentInfo,
		allowedSlash:   allowedSlash,
		report:         report,
		out:            out,
		queue:          q,
		cancel:         cancel,
		phase:          "idle",
		permMode:       initMode,
		webOn:          reg.Web,
		sentPrompt:     make(map[int64]bool),
		pendingPrompts: make(map[int64]bool),
		promptTurn:     make(map[int64]string),
		openPerms:      make(map[string]bool),
	}

	queueCtx, queueCancel := context.WithCancel(context.Background())
	var queueWG sync.WaitGroup
	queueWG.Add(1)
	go func() {
		defer queueWG.Done()
		q.run(queueCtx)
	}()

	b.enqueueState()
	b.writeOut(stdioOutMsg{
		Kind:      "ready",
		SessionID: cfg.SessionID,
		HostID:    hostID,
		URL:       cfg.ViewerURL,
		Web:       reg.Web,
	})

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		b.heartbeatLoop(runCtx)
	}()
	go func() {
		defer wg.Done()
		b.pollLoop(runCtx)
	}()

	b.readStdin(runCtx, in)
	cancel()
	wg.Wait()

	b.stateMu.Lock()
	b.phase = "ended"
	b.turnID = nil
	b.stateMu.Unlock()
	b.enqueueState()
	q.drain(3 * time.Second)
	q.stop()
	queueCancel()
	queueWG.Wait()
	return nil
}

func (b *stdioBridge) writeOut(m stdioOutMsg) {
	data, err := json.Marshal(m)
	if err != nil {
		return
	}
	b.outMu.Lock()
	defer b.outMu.Unlock()
	if _, err := b.out.Write(append(data, '\n')); err != nil {
		b.report("console stdio write: " + err.Error())
	}
}

func (b *stdioBridge) nextEventKey(prefix string) string {
	b.stateMu.Lock()
	b.eventSeq++
	n := b.eventSeq
	b.stateMu.Unlock()
	return fmt.Sprintf("%s%d", prefix, n)
}

func (b *stdioBridge) currentControlLocked() *livestream.HostControl {
	if b.permMode == permModeBypass {
		return &livestream.HostControl{On: false, Reason: livestream.ControlBypass}
	}
	return &livestream.HostControl{On: true}
}

func (b *stdioBridge) enqueueState() {
	b.stateMu.Lock()
	var turnCopy *string
	if b.turnID != nil {
		s := *b.turnID
		turnCopy = &s
	}
	st := livestream.HostState{
		HostID:            b.hostID,
		Phase:             b.phase,
		TurnID:            turnCopy,
		PermissionMode:    b.permMode,
		TerminalsAttached: 1,
		Agent:             b.agentInfo,
		Control:           b.currentControlLocked(),
	}
	b.stateMu.Unlock()
	b.queue.replaceState(func(ctx context.Context) error {
		return b.cfg.Client.PostHostState(ctx, b.cfg.SessionID, st)
	})
}

func (b *stdioBridge) enqueueEvent(key, kind string, body any) {
	raw, err := json.Marshal(body)
	if err != nil {
		return
	}
	ev := livestream.HostEvent{
		Key:  key,
		Kind: kind,
		Body: raw,
		At:   time.Now().UTC(),
	}
	b.queue.addEvent("event "+kind, func(ctx context.Context) error {
		if _, err := b.cfg.Client.PostHostEvents(ctx, b.cfg.SessionID, b.hostID, []livestream.HostEvent{ev}); err != nil {
			return fmt.Errorf("post host event %s: %w", kind, err)
		}
		return nil
	})
}

func (b *stdioBridge) heartbeatLoop(ctx context.Context) {
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := b.cfg.Client.Heartbeat(ctx, b.cfg.SessionID, b.hostID); err != nil && ctx.Err() == nil {
				b.report("console heartbeat: " + err.Error())
				if he, ok := errors.AsType[*livestream.HostError](err); ok && he.Code == livestream.CodeHostSuperseded {
					b.queue.stop()
					b.cancel()
					return
				}
			}
		}
	}
}

func (b *stdioBridge) pollLoop(ctx context.Context) {
	var cursor int64
	var hasAfter bool
	var invalidCursorStreak int
	for ctx.Err() == nil {
		res, err := b.cfg.Client.PollCommands(ctx, b.cfg.SessionID, b.hostID, cursor, hasAfter, 15*time.Second)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if he, ok := errors.AsType[*livestream.HostError](err); ok {
				if he.Code == livestream.CodeInvalidCursor {
					hasAfter = false
					cursor = 0
					invalidCursorStreak++
					if invalidCursorStreak > 1 {
						b.report("console poll: repeated invalid_cursor; backing off")
						select {
						case <-ctx.Done():
							return
						case <-time.After(2 * time.Second):
						}
					}
					continue
				}
				if he.Code == livestream.CodeHostSuperseded {
					b.queue.stop()
					b.cancel()
					return
				}
			}
			b.report("console poll: " + err.Error())
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
			continue
		}
		invalidCursorStreak = 0
		cursor = res.Cursor
		hasAfter = true
		b.handleClaimed(res.Claimed)
		if b.handleCommands(res.Commands) {
			return
		}
	}
}

func (b *stdioBridge) handleClaimed(claimed []livestream.HostPrompt) {
	for _, p := range claimed {
		b.stateMu.Lock()
		already := b.sentPrompt[p.Seq]
		if !already {
			b.sentPrompt[p.Seq] = true
		}
		permMode := b.permMode
		webOn := b.webOn
		b.stateMu.Unlock()
		if already {
			continue
		}
		if permMode == permModeBypass {
			b.cancelPrompt(p.Seq, livestream.PromptBypass)
			continue
		}
		if !webOn {
			b.cancelPrompt(p.Seq, livestream.PromptWebOff)
			continue
		}
		if !isAllowedPageText(p.Text, b.allowedSlash) {
			b.cancelPrompt(p.Seq, livestream.PromptRefused)
			continue
		}
		b.stateMu.Lock()
		b.pendingPrompts[p.Seq] = true
		b.stateMu.Unlock()
		b.enqueueEvent(fmt.Sprintf("p%d.sent", p.Seq), livestream.EventPromptSent, struct {
			Seq int64 `json:"seq"`
		}{p.Seq})
		b.writeOut(stdioOutMsg{
			Kind: "cmd.prompt",
			Seq:  p.Seq,
			Text: p.Text,
		})
	}
}

func (b *stdioBridge) cancelPrompt(seq int64, why string) {
	b.enqueueEvent(fmt.Sprintf("p%d.cancelled", seq), livestream.EventPromptCancelled, struct {
		Seq int64  `json:"seq"`
		Why string `json:"why"`
	}{seq, why})
}

func (b *stdioBridge) expireCommand(seq int64) {
	b.enqueueEvent(fmt.Sprintf("cmd%d.expired", seq), livestream.EventCommandExpired, struct {
		Seq int64  `json:"seq"`
		Why string `json:"why"`
	}{seq, livestream.CommandLate})
}

func (b *stdioBridge) handleCommands(cmds []livestream.HostCommand) bool {
	for _, cmd := range cmds {
		switch cmd.Kind {
		case livestream.CommandDecision:
			if cmd.AgeMS > maxCommandAgeMS {
				b.expireCommand(cmd.Seq)
				continue
			}
			b.stateMu.Lock()
			ctrlOn := b.currentControlLocked().On
			b.stateMu.Unlock()
			if !ctrlOn {
				continue
			}
			var body struct {
				RequestID string `json:"request_id"`
				Decision  string `json:"decision"`
			}
			if json.Unmarshal(cmd.Body, &body) == nil && body.RequestID != "" &&
				(body.Decision == decisionAllow || body.Decision == decisionDeny) {
				b.stateMu.Lock()
				open := b.openPerms[body.RequestID]
				if open {
					delete(b.openPerms, body.RequestID)
				}
				b.stateMu.Unlock()
				if !open {
					continue
				}
				b.writeOut(stdioOutMsg{
					Kind:      "cmd.decision",
					RequestID: body.RequestID,
					Decision:  body.Decision,
				})
			}
		case livestream.CommandStop:
			if cmd.AgeMS > maxCommandAgeMS {
				b.expireCommand(cmd.Seq)
				continue
			}
			b.handleStopCommand(cmd.Body)
		case livestream.CommandEnd:
			b.writeOut(stdioOutMsg{Kind: "cmd.end"})
			b.cancel()
			return true
		}
	}
	return false
}

func (b *stdioBridge) handleStopCommand(raw json.RawMessage) {
	var body livestream.StopBody
	if err := json.Unmarshal(raw, &body); err != nil && len(raw) > 0 {
		b.report("console stop body: " + err.Error())
		return
	}
	b.stateMu.Lock()
	ctrlOn := b.currentControlLocked().On
	var activeTurn string
	if b.turnID != nil {
		activeTurn = *b.turnID
	}
	if !ctrlOn {
		b.stateMu.Unlock()
		return
	}
	if body.PromptSeq > 0 {
		if b.pendingPrompts[body.PromptSeq] {
			delete(b.pendingPrompts, body.PromptSeq)
			b.stateMu.Unlock()
			b.cancelPrompt(body.PromptSeq, livestream.PromptStopped)
			return
		}
		targetTurn := b.promptTurn[body.PromptSeq]
		b.stateMu.Unlock()
		if targetTurn != "" && targetTurn == activeTurn {
			b.writeOut(stdioOutMsg{Kind: "cmd.stop", TurnID: targetTurn})
		}
		return
	}
	b.stateMu.Unlock()
	if body.TurnID != "" && body.TurnID == activeTurn {
		b.writeOut(stdioOutMsg{Kind: "cmd.stop", TurnID: body.TurnID})
	}
}

// readStdin pumps NDJSON lines from in in a helper goroutine so cancelling ctx
// (for example on page End or a signal) returns promptly without waiting for
// scanner.Scan() to unblock.
func (b *stdioBridge) readStdin(ctx context.Context, in io.Reader) {
	lines := make(chan string, 16)
	go func() {
		defer close(lines)
		scanner := bufio.NewScanner(in)
		scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
		for scanner.Scan() {
			select {
			case lines <- scanner.Text():
			case <-ctx.Done():
				return
			}
		}
		if err := scanner.Err(); err != nil && ctx.Err() == nil {
			b.report("console stdio read: " + err.Error())
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case raw, ok := <-lines:
			if !ok {
				return
			}
			line := strings.TrimSpace(raw)
			if line == "" {
				continue
			}
			var msg stdioInMsg
			if err := json.Unmarshal([]byte(line), &msg); err != nil {
				b.report("console stdio bad json: " + err.Error())
				continue
			}
			b.handleInMsg(msg)
		}
	}
}

func (b *stdioBridge) handleInMsg(msg stdioInMsg) {
	switch msg.Kind {
	case "permission.mode":
		if msg.PermissionMode == "" {
			return
		}
		b.stateMu.Lock()
		changed := b.permMode != msg.PermissionMode
		b.permMode = msg.PermissionMode
		b.stateMu.Unlock()
		if changed {
			b.enqueueState()
		}
	case "turn.start":
		tid := msg.TurnID
		b.stateMu.Lock()
		b.phase = "active"
		if tid != "" {
			b.turnID = &tid
		}
		if msg.PermissionMode != "" {
			b.permMode = msg.PermissionMode
		}
		mode := b.permMode
		b.stateMu.Unlock()
		b.enqueueEvent(b.nextEventKey("e"), "turn.start", struct {
			TurnID         string `json:"turn_id"`
			PermissionMode string `json:"permission_mode"`
		}{tid, mode})
		b.enqueueState()
	case "turn.end":
		b.stateMu.Lock()
		b.phase = "idle"
		b.turnID = nil
		clear(b.openPerms)
		b.stateMu.Unlock()
		reason := msg.Reason
		if reason == "" {
			reason = "completed"
		}
		b.enqueueEvent(b.nextEventKey("e"), "turn.end", struct {
			TurnID string `json:"turn_id"`
			Reason string `json:"reason"`
		}{msg.TurnID, reason})
		b.enqueueState()
	case "permission.ask":
		if msg.RequestID == "" {
			return
		}
		b.stateMu.Lock()
		b.openPerms[msg.RequestID] = true
		b.stateMu.Unlock()
		summary, truncated, redacted := summarize(msg.Summary)
		reqID := msg.RequestID
		open := livestream.PermissionOpen{
			Tool:             msg.Tool,
			Summary:          summary,
			SummaryTruncated: truncated,
			SummaryRedacted:  redacted,
		}
		b.queue.add("permission "+reqID, func(ctx context.Context) error {
			if _, err := b.cfg.Client.OpenPermission(ctx, b.cfg.SessionID, b.hostID, reqID, open); err != nil {
				return fmt.Errorf("open permission %s: %w", reqID, err)
			}
			return nil
		})
	case "permission.resolved":
		reqID := msg.RequestID
		b.stateMu.Lock()
		delete(b.openPerms, reqID)
		b.stateMu.Unlock()
		res, ok := normalizePermissionResolve(msg)
		if !ok {
			return
		}
		b.queue.add("permission "+reqID+" resolve", func(ctx context.Context) error {
			if _, err := b.cfg.Client.ResolvePermission(ctx, b.cfg.SessionID, b.hostID, reqID, res); err != nil {
				return fmt.Errorf("resolve permission %s: %w", reqID, err)
			}
			return nil
		})
	case "prompt.read":
		b.stateMu.Lock()
		delete(b.pendingPrompts, msg.Seq)
		if msg.TurnID != "" {
			b.promptTurn[msg.Seq] = msg.TurnID
		}
		b.stateMu.Unlock()
		b.enqueueEvent(fmt.Sprintf("p%d.read", msg.Seq), livestream.EventPromptRead, struct {
			Seq    int64  `json:"seq"`
			TurnID string `json:"turn_id"`
		}{msg.Seq, msg.TurnID})
	case "prompt.cancelled":
		b.stateMu.Lock()
		delete(b.pendingPrompts, msg.Seq)
		b.stateMu.Unlock()
		why := msg.Why
		if why == "" {
			why = livestream.PromptWriteFailed
		}
		b.cancelPrompt(msg.Seq, why)
	case "session.end":
		b.cancel()
	}
}

func normalizePermissionResolve(msg stdioInMsg) (livestream.PermissionResolve, bool) {
	if msg.Expired != "" {
		exp := msg.Expired
		if exp != "turn_end" && exp != "session_end" {
			exp = "turn_end"
		}
		return livestream.PermissionResolve{Expired: exp}, true
	}
	dec := msg.Decision
	if dec == "" {
		dec = msg.State
	}
	switch dec {
	case decisionAllow, "allowed":
		dec = decisionAllow
	case decisionDeny, "denied":
		dec = decisionDeny
	default:
		return livestream.PermissionResolve{}, false
	}
	via := msg.AnsweredVia
	if via != "terminal" {
		via = "web"
	}
	return livestream.PermissionResolve{
		Decision: dec,
		Via:      via,
		Reason:   msg.Reason,
	}, true
}
