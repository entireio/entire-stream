package console

// What the agent reports, and what the host makes of it: the terminals'
// lines, the turn, permission requests, and the state and events sent to
// entire-api.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/entireio/entire-stream/internal/livestream"
)

func (h *host) report(r Report) {
	h.reports, h.quietPassed = h.reports+1, false
	switch r.Kind {
	case ReportTurnStart:
		h.waiting = max(h.waiting-1, 0)
		// Agent-supplied text, redacted once here, as everything sent is.
		h.mode = redactCut(r.PermissionMode, 64)
		h.version, h.model = or(redactCut(r.Version, 128), h.version), or(redactCut(r.Model, 128), h.model)
		if h.phase != phaseActive { // a turn the host didn't start (a background task's) counts too
			h.turnStarted()
		}
	case ReportMessage:
		for _, l := range lines(r.Message) {
			h.msgs.add(wireMsg{Type: msgLine, Line: &l})
		}
	case ReportPermission:
		h.permissionAsked(r.Permission)
	case ReportTasks:
		h.tasks = hostTasks(r.Tasks)
	case ReportSubagents:
		h.subagents = hostSubagents(r.Subagents)
	case ReportTurnEnd:
		h.turnEnded(r.Reason)
	case ReportOutput:
		h.msgs.add(wireMsg{Type: msgLine, Line: &Line{Kind: lineOutput, Text: r.Text}})
	}
	h.armCommandQuiet() // a page command's output goes on: its quiet starts again
	h.dirty = true
	h.sayControl() // a turn's mode may have turned control on
}

// fieldTurnID is the turn's field in the host's events.
const fieldTurnID = "turn_id"

func (h *host) turnStarted() {
	id, err := livestream.NewID()
	if err != nil {
		id = fmt.Sprintf("t%d", h.cfg.Clock.Now().UnixNano())
	}
	h.phase, h.turnID, h.interruptBy = phaseActive, id, ""
	h.termPrompt = false // the turn took the terminal's prompt
	h.turned = true      // the report just before set the mode, or none
	body := map[string]string{fieldTurnID: id}
	if h.mode != "" {
		body["permission_mode"] = h.mode
	}
	h.event("turn.start", body)
	h.pageTurnStarted()
}

func (h *host) turnEnded(reason TurnReason) {
	h.expirePermissions("turn_end")
	if h.phase == phaseActive {
		body := map[string]string{fieldTurnID: h.turnID, "reason": string(reason)}
		if reason == TurnInterrupted && h.interruptBy != "" {
			body["by"] = h.interruptBy
		}
		h.event("turn.end", body)
		if reason == TurnInterrupted {
			h.notice(noticeInterrupted)
		}
	}
	h.pageTurnEnded()
	h.phase, h.turnID, h.interruptBy = phaseIdle, "", ""
	h.termPrompt = false
}

func (h *host) permissionAsked(p Permission) {
	if _, open := h.perms[p.RequestID]; open || p.RequestID == "" {
		return // reported twice, or with no id to answer by
	}
	summary, truncated, redacted := summarize(p.Summary)
	tool := redactCut(p.Tool, 256)
	view := PermissionView{RequestID: p.RequestID, Tool: tool, Summary: summary, Subagent: p.Subagent}
	asked := &openPermission{view: view}
	h.perms[p.RequestID] = asked
	h.permOrder = append(h.permOrder, p.RequestID)
	h.msgs.add(wireMsg{Type: msgPermission, Permission: &view})
	open := livestream.PermissionOpen{Tool: tool, Summary: summary, SummaryTruncated: truncated, SummaryRedacted: redacted}
	if p.SubagentID != "" {
		open.Subagent = &livestream.PermissionSubagent{ID: cutBytes(p.SubagentID, 256), Description: redactCut(p.Subagent, maxDescBytes)}
	}
	id := p.RequestID
	h.callAPI("permission "+id, func(ctx context.Context) error {
		if h.logFull.Load() {
			asked.unsent.Store(true)
			return nil
		}
		_, err := h.cfg.API.OpenPermission(ctx, h.cfg.SessionID, h.cfg.HostID, id, open)
		if isCode(err, livestream.CodeTooManyPermissions) || isCode(err, livestream.CodeControlLogFull) {
			asked.unsent.Store(true) // answered here only
		}
		return err
	})
}

// lines are the printed lines of a message: the agent's text and tool
// calls (a subagent's one deeper).
func lines(m Message) []Line {
	depth := 0
	if m.Parent != "" {
		depth = 1
	}
	var out []Line
	for _, p := range m.Parts {
		switch {
		case p.Kind == PartText && m.Role == "assistant" && strings.TrimSpace(p.Text) != "":
			out = append(out, Line{Kind: lineText, Text: p.Text, Depth: depth})
		case p.Kind == PartToolUse:
			out = append(out, Line{Kind: lineTool, Text: strings.TrimSpace(p.Tool + " " + p.Summary), Depth: depth})
		}
	}
	return out
}

// The contract's bounds on host/state's lists.
const (
	maxSubagents = 64
	maxTasks     = 256
	maxTaskBytes = 64 << 10
	maxTaskCmd   = 256
	maxIDBytes   = 256
	maxDescBytes = 4096
	maxTypeBytes = 128
)

func hostTasks(ts []Task) []livestream.HostTask {
	out := []livestream.HostTask{}
	total := 0
	for _, t := range ts {
		command, _ := redactText(t.Command)
		cmd := []rune(command)
		if len(cmd) > maxTaskCmd {
			cmd = cmd[:maxTaskCmd]
		}
		x := livestream.HostTask{ID: cutBytes(t.ID, maxIDBytes), Command: string(cmd)}
		if x.ID == "" {
			continue
		}
		total += len(x.ID) + len(x.Command)
		if len(out) == maxTasks || total > maxTaskBytes {
			break
		}
		out = append(out, x)
	}
	return out
}

func hostSubagents(ss []Subagent) []livestream.HostSubagent {
	out := []livestream.HostSubagent{}
	for _, s := range ss {
		if s.ID == "" {
			continue
		}
		if len(out) == maxSubagents {
			break
		}
		out = append(out, livestream.HostSubagent{ID: cutBytes(s.ID, maxIDBytes), Description: redactCut(s.Description, maxDescBytes),
			Type: redactCut(s.Type, maxTypeBytes), ToolUseID: cutBytes(s.ToolUseID, maxIDBytes)})
	}
	return out
}

// redactCut is s redacted, then cut: a secret cut in half is no longer
// recognised, so the order matters.
func redactCut(s string, n int) string {
	r, _ := redactText(s)
	return cutBytes(r, n)
}

func or(s, fallback string) string {
	if s == "" {
		return fallback
	}
	return s
}

// event appends a control event, in order with the host's other calls (the
// first dropped in a long outage: callQueue.addEvent).
func (h *host) event(kind string, body any) {
	data, err := json.Marshal(body)
	if err != nil {
		return
	}
	h.nEvent++
	ev := livestream.HostEvent{Key: fmt.Sprintf("e%d", h.nEvent), Kind: kind, Body: data, At: h.cfg.Clock.Now()}
	if h.quiet {
		return
	}
	h.calls.addEvent(kind, func(ctx context.Context) error {
		if h.logFull.Load() {
			return nil // the session's control log is full: dropped
		}
		_, err := h.cfg.API.PostHostEvents(ctx, h.cfg.SessionID, h.cfg.HostID, []livestream.HostEvent{ev})
		return err
	})
}

// keptEvent queues control event kind with body through the queue's
// kept path (add, not addEvent): a report the page's state of something
// waits on is never dropped in an outage, and goes past a full log's
// check here (entire-api decides). key is the event's own (a retry, or
// the same report again, adds it once).
func (h *host) keptEvent(key, kind string, body any) {
	data, err := json.Marshal(body)
	if err != nil {
		return
	}
	ev := livestream.HostEvent{Key: key, Kind: kind, Body: data, At: h.cfg.Clock.Now()}
	h.callAPI(kind+" "+key, func(ctx context.Context) error {
		_, err := h.cfg.API.PostHostEvents(ctx, h.cfg.SessionID, h.cfg.HostID, []livestream.HostEvent{ev})
		return err
	})
}

// callAPI queues a call unless the host stopped reporting.
func (h *host) callAPI(what string, call func(context.Context) error) {
	if !h.quiet {
		h.calls.add(what, call)
	}
}

func (h *host) notice(text string) {
	h.msgs.add(wireMsg{Type: msgLine, Line: &Line{Kind: lineNotice, Text: text}})
}

// fail shows f on the terminals and in the log; logged also sends it to
// entire-api (a failure event and host/state's last_error).
func (h *host) fail(f Failure, logged bool) {
	if f.SessionID == "" {
		f.SessionID = h.cfg.SessionID
	}
	if f.Machine == "" && f.Kind != FailAlreadyRunning {
		f.Machine = h.cfg.Machine
	}
	what, fix := f.Message(h.cfg.Names)
	h.msgs.add(wireMsg{Type: msgLine, Line: &Line{Kind: lineFailure, Text: what, Fix: fix}})
	h.cfg.Log(fmt.Sprintf("console: %s: %s", f.Kind, what))
	if logged {
		h.lastErr = f.reported()
		h.event("failure", h.lastErr)
		h.dirty = true
	}
}

// flushState queues the host's state and shows the status line, once per
// handled event at most; a state the same as the last queued isn't sent
// again.
func (h *host) flushState() {
	if !h.dirty {
		return
	}
	h.dirty = false
	h.msgs.add(wireMsg{Type: msgStatus, Status: h.status()})
	if h.quiet {
		return
	}
	st := livestream.HostState{HostID: h.cfg.HostID, Phase: h.phase, PermissionMode: h.mode, TerminalsAttached: max(h.terminals, 0),
		Subagents: append([]livestream.HostSubagent{}, h.subagents...), BackgroundTasks: append([]livestream.HostTask{}, h.tasks...),
		LastError: h.lastErr, Agent: h.agent(), Control: h.control()}
	if h.turnID != "" {
		id := h.turnID
		st.TurnID = &id
	}
	sent, err := json.Marshal(st)
	if err == nil && bytes.Equal(sent, h.sentState) {
		return
	}
	h.sentState = sent
	h.calls.replaceState(func(ctx context.Context) error {
		return h.cfg.API.PostHostState(ctx, h.cfg.SessionID, st)
	})
}

// resendState sends the state again even unchanged: entire-api settled
// the host offline meanwhile (its turn ended, its phase idle).
func (h *host) resendState() {
	h.sentState, h.dirty = nil, true
}

func (h *host) status() *StatusView {
	agent := ""
	if h.version != "" {
		agent = h.cfg.Product + " " + h.version
	}
	return &StatusView{Phase: h.phase, Mode: h.mode, Agent: agent}
}
