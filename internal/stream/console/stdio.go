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

	"github.com/entireio/cli/redact"
	"github.com/entireio/entire-stream/internal/livestream"
)

// StdioConfig configures RunStdio, the agent-agnostic stdin/stdout NDJSON
// console bridge used by native-TUI agent plugins (Claude Code, Pi, OpenCode).
type StdioConfig struct {
	Client       *livestream.Client
	SessionID    string
	AgentName    string
	AgentVersion string
	Machine      string
	ViewerURL    string
	RepoDir      string
	Report       func(string)
}

// pageAllowedCommands is the fail-closed allowlist of slash commands the web
// page may send to the agent. Any other leading "/" command is cancelled with
// PromptRefused before reaching the plugin.
var pageAllowedCommands = map[string]bool{
	"/compact": true,
	"/cost":    true,
	"/model":   true,
	"/exit":    true,
}

func isAllowedPageText(text string) bool {
	trimmed := strings.TrimSpace(text)
	if !strings.HasPrefix(trimmed, "/") {
		return true
	}
	cmd, _, _ := strings.Cut(trimmed, " ")
	return pageAllowedCommands[strings.ToLower(cmd)]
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
	AnsweredVia    string `json:"answered_via,omitempty"`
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
	cfg       StdioConfig
	hostID    string
	agentInfo *livestream.HostAgent
	report    func(string)
	out       io.Writer
	outMu     sync.Mutex

	stateMu    sync.Mutex
	phase      string
	turnID     *string
	permMode   string
	eventSeq   int64
	sentPrompt map[int64]bool
}

// RunStdio connects a native agent plugin (speaking NDJSON on in/out) to
// entire-api's /api/v1 console host routes. It returns when in reaches EOF,
// the plugin sends session.end, the page sends End, or ctx is cancelled.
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

	hostID, err := livestream.NewULID()
	if err != nil {
		return fmt.Errorf("console host id: %w", err)
	}
	agentInfo := &livestream.HostAgent{Name: cfg.AgentName, Version: cfg.AgentVersion}
	reg, err := cfg.Client.RegisterHost(ctx, cfg.SessionID, livestream.HostRegister{
		HostID:  hostID,
		Machine: machine,
		Agent:   agentInfo,
		Control: &livestream.HostControl{On: true},
	})
	if err != nil {
		return fmt.Errorf("register console stdio host: %w", err)
	}

	b := &stdioBridge{
		cfg:        cfg,
		hostID:     hostID,
		agentInfo:  agentInfo,
		report:     report,
		out:        out,
		phase:      "idle",
		permMode:   "default",
		sentPrompt: make(map[int64]bool),
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	b.postState(runCtx)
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
		b.pollLoop(runCtx, cancel)
	}()

	b.readStdin(runCtx, cancel, in)
	cancel()
	wg.Wait()

	endCtx, endCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer endCancel()
	b.stateMu.Lock()
	b.phase = "ended"
	b.turnID = nil
	b.stateMu.Unlock()
	b.postState(endCtx)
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

func (b *stdioBridge) postState(ctx context.Context) {
	b.stateMu.Lock()
	ctrl := &livestream.HostControl{On: true}
	if b.permMode == "bypassPermissions" {
		ctrl = &livestream.HostControl{On: false, Reason: livestream.ControlBypass}
	}
	st := livestream.HostState{
		HostID:            b.hostID,
		Phase:             b.phase,
		TurnID:            b.turnID,
		PermissionMode:    b.permMode,
		TerminalsAttached: 1,
		Agent:             b.agentInfo,
		Control:           ctrl,
	}
	b.stateMu.Unlock()
	if err := b.cfg.Client.PostHostState(ctx, b.cfg.SessionID, st); err != nil {
		b.report("console host state: " + err.Error())
	}
}

func (b *stdioBridge) postEvent(ctx context.Context, key, kind string, body any) {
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
	if _, err := b.cfg.Client.PostHostEvents(ctx, b.cfg.SessionID, b.hostID, []livestream.HostEvent{ev}); err != nil {
		b.report("console event " + kind + ": " + err.Error())
	}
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
			}
		}
	}
}

func (b *stdioBridge) pollLoop(ctx context.Context, cancel context.CancelFunc) {
	var cursor int64
	var hasAfter bool
	for ctx.Err() == nil {
		res, err := b.cfg.Client.PollCommands(ctx, b.cfg.SessionID, b.hostID, cursor, hasAfter, 15*time.Second)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if he, ok := errors.AsType[*livestream.HostError](err); ok && he.Code == livestream.CodeInvalidCursor {
				hasAfter = false
				cursor = 0
				continue
			}
			b.report("console poll: " + err.Error())
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
			continue
		}
		cursor = res.Cursor
		hasAfter = true
		b.handleClaimed(ctx, res.Claimed)
		if b.handleCommands(res.Commands, cancel) {
			return
		}
	}
}

func (b *stdioBridge) handleClaimed(ctx context.Context, claimed []livestream.HostPrompt) {
	for _, p := range claimed {
		b.stateMu.Lock()
		already := b.sentPrompt[p.Seq]
		if !already {
			b.sentPrompt[p.Seq] = true
		}
		b.stateMu.Unlock()
		if already {
			continue
		}
		if !isAllowedPageText(p.Text) {
			b.postEvent(ctx, fmt.Sprintf("p%d.cancelled", p.Seq), livestream.EventPromptCancelled, struct {
				Seq int64  `json:"seq"`
				Why string `json:"why"`
			}{p.Seq, livestream.PromptRefused})
			continue
		}
		b.postEvent(ctx, fmt.Sprintf("p%d.sent", p.Seq), livestream.EventPromptSent, struct {
			Seq int64 `json:"seq"`
		}{p.Seq})
		b.writeOut(stdioOutMsg{
			Kind: "cmd.prompt",
			Seq:  p.Seq,
			Text: p.Text,
		})
	}
}

func (b *stdioBridge) handleCommands(cmds []livestream.HostCommand, cancel context.CancelFunc) bool {
	for _, cmd := range cmds {
		switch cmd.Kind {
		case livestream.CommandDecision:
			var body struct {
				RequestID string `json:"request_id"`
				Decision  string `json:"decision"`
			}
			if json.Unmarshal(cmd.Body, &body) == nil && body.RequestID != "" {
				b.writeOut(stdioOutMsg{
					Kind:      "cmd.decision",
					RequestID: body.RequestID,
					Decision:  body.Decision,
				})
			}
		case livestream.CommandStop:
			var body struct {
				TurnID string `json:"turn_id"`
			}
			if err := json.Unmarshal(cmd.Body, &body); err != nil && len(cmd.Body) > 0 {
				b.report("console stop body: " + err.Error())
			}
			b.writeOut(stdioOutMsg{
				Kind:   "cmd.stop",
				TurnID: body.TurnID,
			})
		case livestream.CommandEnd:
			b.writeOut(stdioOutMsg{Kind: "cmd.end"})
			cancel()
			return true
		}
	}
	return false
}

func (b *stdioBridge) readStdin(ctx context.Context, cancel context.CancelFunc, in io.Reader) {
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for scanner.Scan() {
		if ctx.Err() != nil {
			return
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var msg stdioInMsg
		if err := json.Unmarshal([]byte(line), &msg); err != nil {
			b.report("console stdio bad json: " + err.Error())
			continue
		}
		b.handleInMsg(ctx, cancel, msg)
	}
}

func (b *stdioBridge) handleInMsg(ctx context.Context, cancel context.CancelFunc, msg stdioInMsg) {
	switch msg.Kind {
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
		b.postEvent(ctx, b.nextEventKey("e"), "turn.start", struct {
			TurnID         string `json:"turn_id"`
			PermissionMode string `json:"permission_mode"`
		}{tid, mode})
		b.postState(ctx)
	case "turn.end":
		b.stateMu.Lock()
		b.phase = "idle"
		b.turnID = nil
		b.stateMu.Unlock()
		reason := msg.Reason
		if reason == "" {
			reason = "completed"
		}
		b.postEvent(ctx, b.nextEventKey("e"), "turn.end", struct {
			TurnID string `json:"turn_id"`
			Reason string `json:"reason"`
		}{msg.TurnID, reason})
		b.postState(ctx)
	case "permission.ask":
		summary := msg.Summary
		redacted := false
		if summary != "" {
			cleaned := redact.String(summary)
			redacted = cleaned != summary
			summary = cleaned
		}
		if _, err := b.cfg.Client.OpenPermission(ctx, b.cfg.SessionID, b.hostID, msg.RequestID, livestream.PermissionOpen{
			Tool:            msg.Tool,
			Summary:         summary,
			SummaryRedacted: redacted,
		}); err != nil {
			b.report("console open permission: " + err.Error())
		}
	case "permission.resolved":
		via := msg.AnsweredVia
		if via == "" {
			via = "web"
		}
		if _, err := b.cfg.Client.ResolvePermission(ctx, b.cfg.SessionID, b.hostID, msg.RequestID, livestream.PermissionResolve{
			Decision: msg.State,
			Via:      via,
			Reason:   msg.Reason,
		}); err != nil {
			b.report("console resolve permission: " + err.Error())
		}
	case "prompt.read":
		b.postEvent(ctx, fmt.Sprintf("p%d.read", msg.Seq), livestream.EventPromptRead, struct {
			Seq    int64  `json:"seq"`
			TurnID string `json:"turn_id"`
		}{msg.Seq, msg.TurnID})
	case "prompt.cancelled":
		why := msg.Why
		if why == "" {
			why = livestream.PromptWriteFailed
		}
		b.postEvent(ctx, fmt.Sprintf("p%d.cancelled", msg.Seq), livestream.EventPromptCancelled, struct {
			Seq int64  `json:"seq"`
			Why string `json:"why"`
		}{msg.Seq, why})
	case "session.end":
		cancel()
	}
}
