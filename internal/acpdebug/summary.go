package acpdebug

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// message is the subset of a JSON-RPC 2.0 message the server inspects.
type message struct {
	ID     json.RawMessage `json:"id,omitempty"`
	Method string          `json:"method,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  json.RawMessage `json:"error,omitempty"`
}

func (m message) isRequest() bool { return m.Method != "" && len(m.ID) > 0 }

// knownUpdates lists every sessionUpdate variant we recognize: the v1 spec,
// the v2 draft and RFDs, and the extensions the official Claude Code and
// Codex adapters emit. Anything else is flagged so nothing slips by.
var knownUpdates = map[string]bool{
	// v1
	"user_message_chunk": true, "agent_message_chunk": true, "agent_thought_chunk": true,
	"tool_call": true, "tool_call_update": true, "plan": true,
	"available_commands_update": true, "current_mode_update": true,
	"config_option_update": true, "session_info_update": true, "usage_update": true,
	// v2 draft / RFDs
	"state_update": true, "user_message": true, "agent_message": true, "plan_update": true,
	"subagent_update": true, "session_message": true, "session_message_chunk": true,
	"compaction_update": true, "compaction_summary_chunk": true,
	"terminal_update": true, "terminal_output_chunk": true, "notice": true,
	// adapter extensions (claude-agent-acp, codex-acp)
	"subagent_spawned": true, "subagent_state_update": true,
	"async_task_spawned": true, "async_task_progress": true, "async_task_state_update": true,
	"permission": true,
}

// update is the union of the session/update fields the summaries use.
type update struct {
	Kind       string            `json:"sessionUpdate"`
	Content    json.RawMessage   `json:"content"`
	ToolCallID string            `json:"toolCallId"`
	Name       string            `json:"name"`
	Title      string            `json:"title"`
	ToolKind   string            `json:"kind"`
	Status     string            `json:"status"`
	State      string            `json:"state"`
	StopReason string            `json:"stopReason"`
	Entries    []json.RawMessage `json:"entries"`
	Used       *int64            `json:"used"`
	Size       *int64            `json:"size"`
	Cost       *struct {
		Amount   float64 `json:"amount"`
		Currency string  `json:"currency"`
	} `json:"cost"`
	Locations         []json.RawMessage `json:"locations"`
	RawInput          json.RawMessage   `json:"rawInput"`
	RawOutput         json.RawMessage   `json:"rawOutput"`
	SessionID         string            `json:"sessionId"`         // subagent_update (RFD)
	SubagentSessionID string            `json:"subagentSessionId"` // subagent_spawned/_state_update
	Task              string            `json:"task"`
	AsyncTaskID       string            `json:"asyncTaskId"`
	Description       string            `json:"description"`
	Severity          string            `json:"severity"`
	TerminalID        string            `json:"terminalId"`
	CompactionID      string            `json:"compactionId"`
	CurrentModeID     string            `json:"currentModeId"`
	AvailableCommands []struct {
		Name string `json:"name"`
	} `json:"availableCommands"`
	Meta map[string]json.RawMessage `json:"_meta"`
}

// toolName returns the programmatic tool name: the spec's `name` field, or
// the Claude adapter's _meta.claudeCode.toolName.
func (u update) toolName() string {
	if u.Name != "" {
		return u.Name
	}
	var cc struct {
		ToolName string `json:"toolName"`
	}
	_ = json.Unmarshal(u.Meta["claudeCode"], &cc)
	return cc.ToolName
}

// airMeta is the shared `air` _meta namespace both official adapters use.
type airMeta struct {
	Skill *struct {
		Name string `json:"name"`
		Path string `json:"path"`
	} `json:"skill"`
	Subagent bool `json:"subagent"`
}

func (u update) air() airMeta {
	var a airMeta
	_ = json.Unmarshal(u.Meta["air"], &a)
	return a
}

// skill returns the skill name for a Skill tool call, if any.
func (u update) skill() string {
	if a := u.air(); a.Skill != nil && a.Skill.Name != "" {
		return a.Skill.Name
	}
	if u.toolName() == "Skill" {
		var in struct {
			Skill string `json:"skill"`
		}
		_ = json.Unmarshal(u.RawInput, &in)
		return in.Skill
	}
	return ""
}

const previewLen = 60

// summarize returns a one-line description of a JSON-RPC message.
func summarize(m message) string {
	switch {
	case m.Method == "session/update":
		return "session/update " + summarizeUpdate(m.Params)
	case m.Method == "_entire/agent_error":
		return describeAgentError(m.Params)
	case m.Method == "_entire/agent_message":
		return describeAgentMessage(m.Params)
	case m.Method == "session/request_permission" && m.isRequest():
		return fmt.Sprintf("request session/request_permission id=%s: %s", m.ID, describePermissionAsk(m.Params))
	case m.isRequest():
		return fmt.Sprintf("request %s id=%s", preview(m.Method), m.ID)
	case m.Method != "":
		return "notification " + preview(m.Method)
	case len(m.Error) > 0:
		return fmt.Sprintf("error response id=%s: %s", m.ID, errorText(m.Error))
	case len(m.Result) > 0:
		var r struct {
			Outcome *struct {
				Outcome  string `json:"outcome"`
				OptionID string `json:"optionId"`
			} `json:"outcome"`
		}
		if json.Unmarshal(m.Result, &r) == nil && r.Outcome != nil {
			// The answer to a session/request_permission.
			if r.Outcome.Outcome == "selected" {
				return fmt.Sprintf("response id=%s: selected option %q", m.ID, preview(r.Outcome.OptionID))
			}
			return fmt.Sprintf("response id=%s: %s", m.ID, preview(r.Outcome.Outcome))
		}
		return fmt.Sprintf("response id=%s", m.ID)
	default:
		return "unrecognized JSON-RPC message"
	}
}

func errorText(raw json.RawMessage) string {
	var e struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
	if json.Unmarshal(raw, &e) != nil {
		return string(raw)
	}
	return fmt.Sprintf("%d %s", e.Code, preview(e.Message))
}

func parseUpdate(params json.RawMessage) (sessionID string, u update, ok bool) {
	var p struct {
		SessionID string `json:"sessionId"`
		Update    update `json:"update"`
	}
	if json.Unmarshal(params, &p) != nil || p.Update.Kind == "" {
		return "", update{}, false
	}
	return p.SessionID, p.Update, true
}

func summarizeUpdate(params json.RawMessage) string {
	_, u, ok := parseUpdate(params)
	if !ok {
		return "(unparsed)"
	}
	s := describeUpdate(u)
	if ns := metaNamespaces(u.Meta); len(ns) > 0 {
		s += "  meta:" + strings.Join(ns, ",")
	}
	return s
}

func describeUpdate(u update) string {
	switch u.Kind {
	case "user_message_chunk", "agent_message_chunk", "agent_thought_chunk",
		"user_message", "agent_message", "session_message_chunk", "session_message",
		"compaction_summary_chunk":
		return fmt.Sprintf("%s: %s", u.Kind, describeContent(u.Content))
	case "tool_call", "tool_call_update":
		return describeToolCall(u)
	case "plan":
		return fmt.Sprintf("plan: %d entries", len(u.Entries))
	case "usage_update":
		if u.Used != nil && u.Size != nil {
			s := fmt.Sprintf("usage_update: %d/%d", *u.Used, *u.Size)
			if u.Cost != nil {
				s += fmt.Sprintf(" cost %.4f %s", u.Cost.Amount, preview(u.Cost.Currency))
			}
			return s
		}
	case "state_update":
		if u.StopReason != "" {
			return fmt.Sprintf("state_update: %s (%s)", u.State, u.StopReason)
		}
		if u.State == "" {
			return "state_update"
		}
		return "state_update: " + u.State
	case "available_commands_update":
		names := make([]string, 0, len(u.AvailableCommands))
		for _, c := range u.AvailableCommands {
			names = append(names, "/"+c.Name)
		}
		return fmt.Sprintf("available_commands_update: %d (%s)", len(names), preview(strings.Join(names, " ")))
	case "current_mode_update":
		if u.CurrentModeID != "" {
			return "current_mode_update: " + u.CurrentModeID
		}
	case "session_info_update":
		var parts []string
		if u.Title != "" {
			parts = append(parts, fmt.Sprintf("title %q", preview(u.Title)))
		}
		parts = append(parts, describeEntire(u.Meta["entire"])...)
		if len(parts) > 0 {
			return "session_info_update: " + strings.Join(parts, "; ")
		}
	case "subagent_spawned":
		return fmt.Sprintf("subagent_spawned: %s %q task=%q", u.SubagentSessionID, u.Name, preview(u.Task))
	case "subagent_update":
		return fmt.Sprintf("subagent_update: %s %q", u.SessionID, u.Title)
	case "subagent_state_update":
		return fmt.Sprintf("subagent_state_update: %s → %s", u.SubagentSessionID, u.State)
	case "async_task_spawned":
		return fmt.Sprintf("async_task_spawned: %s %q", u.AsyncTaskID, preview(firstNonEmpty(u.Name, u.Description)))
	case "async_task_progress", "async_task_state_update":
		return fmt.Sprintf("%s: %s %s", u.Kind, u.AsyncTaskID, u.State)
	case "compaction_update":
		return fmt.Sprintf("compaction_update: %s %s", u.CompactionID, u.Status)
	case "terminal_update", "terminal_output_chunk":
		return strings.TrimSpace(fmt.Sprintf("%s: %s %s", u.Kind, u.TerminalID, u.Status))
	case "notice":
		return fmt.Sprintf("notice [%s]: %s", firstNonEmpty(u.Severity, "info"), preview(firstNonEmpty(u.Title, u.Description)))
	}
	return preview(u.Kind)
}

// describeEntire summarizes the _meta.entire events a mirroring client adds
// to session_info_update: the agent's own info, permission requests and
// decisions, cancel requests and turn ends.
func describeEntire(raw json.RawMessage) []string {
	var e struct {
		Agent *struct {
			Initialize struct {
				AgentInfo struct {
					Name    string `json:"name"`
					Version string `json:"version"`
				} `json:"agentInfo"`
			} `json:"initialize"`
			Session struct {
				Modes struct {
					CurrentModeID string `json:"currentModeId"`
				} `json:"modes"`
				Models struct {
					CurrentModelID string `json:"currentModelId"`
				} `json:"models"`
				ConfigOptions []struct {
					ID           string          `json:"id"`
					CurrentValue json.RawMessage `json:"currentValue"`
				} `json:"configOptions"`
			} `json:"session"`
			Command      string `json:"command"`
			Authenticate *struct {
				Params struct {
					MethodID string `json:"methodId"`
				} `json:"params"`
			} `json:"authenticate"`
		} `json:"agent"`
		Permission *struct {
			State      string `json:"state"`
			ToolCallID string `json:"toolCallId"`
			ToolCall   struct {
				ToolCallID string `json:"toolCallId"`
				Title      string `json:"title"`
			} `json:"toolCall"`
			Options []struct {
				Name string `json:"name"`
				Kind string `json:"kind"`
			} `json:"options"`
			Name string `json:"name"`
			Kind string `json:"kind"`
			By   string `json:"by"`
		} `json:"permission"`
		Cancel *struct {
			By string `json:"by"`
		} `json:"cancel"`
		AgentExit *struct {
			Error  string `json:"error"`
			Stderr string `json:"stderr"`
		} `json:"agentExit"`
		Replay *struct {
			State  string `json:"state"`
			Method string `json:"method"`
		} `json:"replay"`
		ClientRequest *struct {
			Method string `json:"method"`
			Params struct {
				ConfigID string `json:"configId"`
				Value    any    `json:"value"`
				ModeID   string `json:"modeId"`
			} `json:"params"`
			Error json.RawMessage `json:"error"`
		} `json:"clientRequest"`
		TurnEnd *struct {
			StopReason string          `json:"stopReason"`
			Error      json.RawMessage `json:"error"`
			Response   struct {
				Usage *tokenUsage `json:"usage"`
			} `json:"response"`
		} `json:"turnEnd"`
	}
	if len(raw) == 0 || json.Unmarshal(raw, &e) != nil {
		return nil
	}
	var out []string
	if a := e.Agent; a != nil {
		s := strings.TrimSpace("agent " + preview(a.Initialize.AgentInfo.Name) + " " + preview(a.Initialize.AgentInfo.Version))
		if a.Initialize.AgentInfo.Name == "" && a.Command != "" {
			s += " (" + preview(a.Command) + ", no agentInfo)"
		}
		if a.Authenticate != nil {
			s += " logged in with " + preview(a.Authenticate.Params.MethodID)
		}
		// Session settings: config options when the agent has them (mode,
		// model, effort, ...), else the older modes/models fields.
		settings := map[string]string{}
		for _, o := range a.Session.ConfigOptions {
			var v any
			if json.Unmarshal(o.CurrentValue, &v) == nil && o.ID != "" {
				settings[o.ID] = fmt.Sprint(v)
			}
		}
		if _, ok := settings["mode"]; !ok && a.Session.Modes.CurrentModeID != "" {
			settings["mode"] = a.Session.Modes.CurrentModeID
		}
		if _, ok := settings["model"]; !ok && a.Session.Models.CurrentModelID != "" {
			settings["model"] = a.Session.Models.CurrentModelID
		}
		for _, k := range []string{"mode", "model", "effort", "fast"} {
			if v, ok := settings[k]; ok {
				s += " " + k + "=" + preview(v)
			}
		}
		out = append(out, s)
	}
	if p := e.Permission; p != nil {
		switch p.State {
		case "pending":
			opts := make([]string, 0, len(p.Options))
			for _, o := range p.Options {
				opts = append(opts, fmt.Sprintf("%q (%s)", preview(o.Name), preview(o.Kind)))
			}
			out = append(out, fmt.Sprintf("permission requested: %s %q options: %s", preview(p.ToolCall.ToolCallID), preview(p.ToolCall.Title), strings.Join(opts, ", ")))
		case "selected":
			out = append(out, fmt.Sprintf("permission %s → %q (%s) by %s", preview(p.ToolCallID), preview(p.Name), preview(p.Kind), preview(p.By)))
		default:
			out = append(out, fmt.Sprintf("permission %s → %s by %s", preview(p.ToolCallID), preview(p.State), preview(p.By)))
		}
	}
	if c := e.Cancel; c != nil {
		out = append(out, "cancel requested by "+preview(c.By))
	}
	if r := e.Replay; r != nil {
		if r.State == "start" {
			out = append(out, "history replay starts ("+preview(r.Method)+"): the updates that follow are history")
		} else {
			out = append(out, "history replay ends ("+preview(r.Method)+")")
		}
	}
	if r := e.ClientRequest; r != nil {
		s := "client request " + preview(r.Method)
		switch {
		case r.Params.ConfigID != "":
			s += fmt.Sprintf(" %s=%s", preview(r.Params.ConfigID), preview(fmt.Sprint(r.Params.Value)))
		case r.Params.ModeID != "":
			s += " mode=" + preview(r.Params.ModeID)
		}
		if len(r.Error) > 0 {
			s += ": failed: " + errorText(r.Error)
		} else {
			s += ": ok"
		}
		out = append(out, s)
	}
	if x := e.AgentExit; x != nil {
		s := "agent exited: " + preview(x.Error)
		if l := lastLine(x.Stderr); l != "" {
			s += " (stderr: " + preview(l) + ")"
		}
		out = append(out, s)
	}
	if t := e.TurnEnd; t != nil {
		var s string
		if len(t.Error) > 0 {
			s = fmt.Sprintf("turn end (%s: %s)", preview(t.StopReason), errorText(t.Error))
		} else if t.StopReason != "" {
			s = fmt.Sprintf("turn end (%s)", preview(t.StopReason))
		} else {
			s = "turn end"
		}
		if u := t.Response.Usage; u != nil {
			s += " tokens: " + u.String()
		}
		out = append(out, s)
	}
	return out
}

// describePermissionAsk summarizes what a permission request asks: the
// tool call's title and the options.
func describePermissionAsk(params json.RawMessage) string {
	var p struct {
		ToolCall struct {
			Title string `json:"title"`
		} `json:"toolCall"`
		Options []struct {
			Name string `json:"name"`
			Kind string `json:"kind"`
		} `json:"options"`
	}
	_ = json.Unmarshal(params, &p)
	opts := make([]string, 0, len(p.Options))
	for _, o := range p.Options {
		opts = append(opts, fmt.Sprintf("%q (%s)", preview(o.Name), preview(o.Kind)))
	}
	return fmt.Sprintf("%q options: %s", preview(p.ToolCall.Title), strings.Join(opts, ", "))
}

// describeAgentError summarizes a mirroring client's report of a failed
// handshake step, with the last line the agent printed to stderr.
func describeAgentError(params json.RawMessage) string {
	var p struct {
		Stage  string          `json:"stage"`
		Error  json.RawMessage `json:"error"`
		Stderr string          `json:"stderr"`
	}
	_ = json.Unmarshal(params, &p)
	s := fmt.Sprintf("agent failed at %s: %s", preview(firstNonEmpty(p.Stage, "?")), errorText(p.Error))
	if l := lastLine(p.Stderr); l != "" {
		s += " (stderr: " + preview(l) + ")"
	}
	return s
}

// describeAgentMessage summarizes an agent message a mirroring client
// forwarded because no other channel carries it, and its answer.
func describeAgentMessage(params json.RawMessage) string {
	var p struct {
		Message struct {
			Method string `json:"method"`
		} `json:"message"`
		Reply struct {
			Error json.RawMessage `json:"error"`
		} `json:"reply"`
	}
	_ = json.Unmarshal(params, &p)
	s := "agent sent " + preview(firstNonEmpty(p.Message.Method, "?"))
	if len(p.Reply.Error) > 0 {
		s += ", answered " + errorText(p.Reply.Error)
	}
	return s
}

func lastLine(s string) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	return strings.TrimSpace(lines[len(lines)-1])
}

// tokenUsage is ACP's per-turn usage in a prompt response.
type tokenUsage struct {
	Input       int64 `json:"inputTokens"`
	Output      int64 `json:"outputTokens"`
	CachedRead  int64 `json:"cachedReadTokens"`
	CachedWrite int64 `json:"cachedWriteTokens"`
	Thought     int64 `json:"thoughtTokens,omitempty"`
	Total       int64 `json:"totalTokens"`
}

func (u tokenUsage) String() string {
	s := fmt.Sprintf("total %d (in %d, out %d, cache read %d, cache write %d", u.Total, u.Input, u.Output, u.CachedRead, u.CachedWrite)
	if u.Thought != 0 {
		s += fmt.Sprintf(", thought %d", u.Thought)
	}
	return s + ")"
}

func describeToolCall(u update) string {
	var b strings.Builder
	b.WriteString(u.Kind + ": " + preview(u.ToolCallID))
	if n := u.toolName(); n != "" {
		b.WriteString(" " + n)
	}
	if sk := u.skill(); sk != "" {
		b.WriteString(" skill=" + sk)
	}
	if agent, ok := isLaunch(u); ok {
		if agent == agentGuess {
			b.WriteString(" (subagent, guess)")
		} else {
			b.WriteString(" (subagent)")
		}
	}
	if u.Title != "" {
		fmt.Fprintf(&b, " %q", preview(u.Title))
	}
	if u.ToolKind != "" {
		b.WriteString(" kind=" + u.ToolKind)
	}
	if u.Status != "" {
		b.WriteString(" [" + u.Status + "]")
	}
	if c := describeToolContent(u.Content); c != "" {
		b.WriteString(" " + c)
	}
	if len(u.Locations) > 0 {
		fmt.Fprintf(&b, " locations=%d", len(u.Locations))
	}
	var raw []string
	if len(u.RawInput) > 0 {
		raw = append(raw, "rawInput")
	}
	if len(u.RawOutput) > 0 {
		raw = append(raw, "rawOutput")
	}
	if len(raw) > 0 {
		b.WriteString(" +" + strings.Join(raw, "+"))
	}
	return b.String()
}

// describeToolContent summarizes tool call content: regular content blocks,
// diffs (path and line counts) and terminals.
func describeToolContent(raw json.RawMessage) string {
	var items []struct {
		Type       string          `json:"type"`
		Content    json.RawMessage `json:"content"`
		Path       string          `json:"path"`
		OldText    *string         `json:"oldText"`
		NewText    string          `json:"newText"`
		TerminalID string          `json:"terminalId"`
	}
	if json.Unmarshal(raw, &items) != nil || len(items) == 0 {
		return ""
	}
	var parts []string
	for _, it := range items {
		switch it.Type {
		case "diff":
			old := ""
			if it.OldText != nil {
				old = *it.OldText
			}
			parts = append(parts, fmt.Sprintf("diff %s -%d/+%d", preview(it.Path), lineCount(old), lineCount(it.NewText)))
		case "terminal":
			parts = append(parts, "terminal "+preview(it.TerminalID))
		case "content":
			parts = append(parts, describeContent(it.Content))
		default:
			parts = append(parts, it.Type)
		}
	}
	return "{" + strings.Join(parts, "; ") + "}"
}

// describeContent summarizes an ACP content block, or a JSON array of blocks.
func describeContent(raw json.RawMessage) string {
	if t := bytes.TrimSpace(raw); len(t) > 0 && t[0] == '[' {
		var blocks []json.RawMessage
		if json.Unmarshal(t, &blocks) != nil || len(blocks) == 0 {
			return "(no content)"
		}
		parts := make([]string, 0, len(blocks))
		for _, b := range blocks {
			parts = append(parts, describeContent(b))
		}
		return strings.Join(parts, "; ")
	}
	var c struct {
		Type     string `json:"type"`
		Text     string `json:"text"`
		Data     string `json:"data"`
		MimeType string `json:"mimeType"`
		URI      string `json:"uri"`
		Name     string `json:"name"`
		Resource struct {
			URI string `json:"uri"`
		} `json:"resource"`
	}
	if json.Unmarshal(raw, &c) != nil {
		return "(no content)"
	}
	switch c.Type {
	case "text":
		return fmt.Sprintf("%q", preview(c.Text))
	case "image", "audio":
		return "<" + strings.Join(strings.Fields(fmt.Sprintf("%s %s %d bytes b64", c.Type, c.MimeType, len(c.Data))), " ") + ">"
	case "resource":
		return "<resource " + c.Resource.URI + ">"
	case "resource_link":
		return fmt.Sprintf("<resource_link %s %s>", c.Name, c.URI)
	case "":
		return "(no content)"
	}
	return "<" + c.Type + ">"
}

// metaNamespaces lists the top-level keys of a _meta object, so extension
// data (claudeCode, codex, air, ...) is always visible in the log.
func metaNamespaces(meta map[string]json.RawMessage) []string {
	ns := make([]string, 0, len(meta))
	for k := range meta {
		ns = append(ns, k)
	}
	sort.Strings(ns)
	return ns
}

func lineCount(s string) int {
	if s == "" {
		return 0
	}
	return strings.Count(strings.TrimSuffix(s, "\n"), "\n") + 1
}

func firstNonEmpty(s ...string) string {
	for _, v := range s {
		if v != "" {
			return v
		}
	}
	return ""
}

func preview(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > previewLen {
		return string(r[:previewLen]) + "…"
	}
	return s
}
