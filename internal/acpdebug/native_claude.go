package acpdebug

// Claude Code transcript records and lifecycle hooks (as forwarded by an
// observer) → ACP updates. The transcript is the content source: each line
// holds one content block of a user or assistant message. Hooks only add
// lifecycle state (approval waits, turn end, failures, session end).

import (
	"encoding/json"
	"fmt"
	"strings"
)

type claudeParser struct {
	session  string
	seen     map[string]bool // transcript record uuids already parsed
	turnOpen bool
	stopped  bool     // the user interrupted the current turn
	prompt   string   // the current turn's promptId
	perms    []string // observed permission questions not yet settled
	permN    int
}

func newClaudeParser(session string) claudeParser {
	return claudeParser{session: session, seen: map[string]bool{}}
}

type claudeRecord struct {
	Type             string `json:"type"`
	Subtype          string `json:"subtype"`
	UUID             string `json:"uuid"`
	SessionID        string `json:"sessionId"`
	PromptID         string `json:"promptId"`
	Timestamp        string `json:"timestamp"`
	IsMeta           bool   `json:"isMeta"`
	IsSidechain      bool   `json:"isSidechain"`
	IsCompactSummary bool   `json:"isCompactSummary"`
	TranscriptOnly   bool   `json:"isVisibleInTranscriptOnly"`
	Content          string `json:"content"` // system records
	Level            string `json:"level"`
	Message          struct {
		ID      string          `json:"id"`
		Content json.RawMessage `json:"content"`
	} `json:"message"`
}

type claudeBlock struct {
	Type      string          `json:"type"`
	Text      string          `json:"text"`
	Thinking  string          `json:"thinking"`
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Input     json.RawMessage `json:"input"`
	ToolUseID string          `json:"tool_use_id"`
	Content   json.RawMessage `json:"content"`
	IsError   bool            `json:"is_error"`
}

func (p *claudeParser) handle(e *emitter, rec nativeRecord) {
	if rec.Kind == "claude.hook" {
		p.hook(e, rec.Payload)
		return
	}
	var r claudeRecord
	if json.Unmarshal(rec.Payload, &r) != nil {
		e.unsupported("claude transcript record that is not an object")
		return
	}
	if r.SessionID != "" && r.SessionID != p.session {
		e.notice(levelWarning, "dropped a transcript record of another session "+r.SessionID)
		return
	}
	if r.UUID != "" {
		if p.seen[r.UUID] {
			return
		}
		p.seen[r.UUID] = true
	}
	if r.IsSidechain { // a subagent's records: a separate session in Claude terms
		return
	}
	switch r.Type {
	case "user":
		p.user(e, r)
	case "assistant":
		p.assistant(e, r)
	case "system":
		p.system(e, r)
	default:
		e.unsupported("claude transcript record type " + r.Type)
	}
}

func (p *claudeParser) user(e *emitter, r claudeRecord) {
	if r.IsMeta || r.IsCompactSummary || r.TranscriptOnly {
		return
	}
	if r.PromptID != "" && r.PromptID != p.prompt {
		p.prompt, p.turnOpen, p.stopped = r.PromptID, true, false // a new turn
	}
	var s string
	if json.Unmarshal(r.Message.Content, &s) == nil {
		p.userText(e, r, s)
		return
	}
	var blocks []claudeBlock
	decodeLenient(r.Message.Content, &blocks)
	for _, b := range blocks {
		switch b.Type {
		case blockText:
			p.userText(e, r, b.Text)
		case "tool_result":
			p.settlePerms(e)
			out := claudeResultText(b.Content)
			status := statusCompleted
			if b.IsError {
				status = statusFailed
			}
			e.toolEnd(b.ToolUseID, status, out, json.RawMessage(nonNull(b.Content)))
		case blockImage:
			p.userText(e, r, "[image]")
		default:
			e.unsupported("claude user content block " + b.Type)
		}
	}
}

func (p *claudeParser) userText(e *emitter, r claudeRecord, text string) {
	switch {
	case strings.HasPrefix(text, "[Request interrupted by user"):
		p.settlePerms(e)
		p.stopped = true
		e.notice("info", "interrupted by the user")
	case strings.HasPrefix(text, "<command-name>"), strings.HasPrefix(text, "<local-command-"),
		strings.HasPrefix(text, "<command-message>"), strings.HasPrefix(text, "<bash-"):
		// Slash-command and local-command wrappers: runtime, not chat.
	default:
		e.userText(r.UUID, text, r.Timestamp)
	}
}

func (p *claudeParser) assistant(e *emitter, r claudeRecord) {
	var blocks []claudeBlock
	if json.Unmarshal(r.Message.Content, &blocks) != nil {
		e.unsupported("claude assistant content that is not a block list")
		return
	}
	for _, b := range blocks {
		switch b.Type {
		case blockText:
			e.agentText(r.Message.ID, b.Text, r.Timestamp)
		case "thinking":
			e.thought(b.Thinking)
		case "redacted_thinking":
		case "tool_use":
			var input any
			decodeLenient(b.Input, &input)
			e.toolStart(b.ID, b.Name, claudeToolTitle(b.Name, input), claudeToolKind(b.Name), input, r.Timestamp)
		default:
			e.unsupported("claude assistant content block " + b.Type)
		}
	}
}

func (p *claudeParser) system(e *emitter, r claudeRecord) {
	switch r.Subtype {
	case "turn_duration":
		if p.stopped {
			p.endTurn(e, "cancelled", "")
		} else {
			p.endTurn(e, "end_turn", "")
		}
	case "compact_boundary":
		e.notice("info", "context compacted")
		p.endTurn(e, "end_turn", "") // the /compact command's turn
	case "api_error":
		e.notice(levelError, "API error: "+r.Content)
	}
}

// hook handles a lifecycle hook's original JSON.
func (p *claudeParser) hook(e *emitter, payload json.RawMessage) {
	var h struct {
		Event            string          `json:"hook_event_name"`
		SessionID        string          `json:"session_id"`
		PromptID         string          `json:"prompt_id"`
		ToolName         string          `json:"tool_name"`
		ToolInput        json.RawMessage `json:"tool_input"`
		Reason           string          `json:"reason"`
		Error            string          `json:"error"`
		ErrorType        string          `json:"error_type"`
		ErrorMessage     string          `json:"error_message"`
		NotificationType string          `json:"notification_type"`
	}
	if json.Unmarshal(payload, &h) != nil || h.Event == "" {
		e.unsupported("claude hook without hook_event_name")
		return
	}
	if h.SessionID != "" && h.SessionID != p.session {
		e.notice("warning", fmt.Sprintf("dropped %s of another session %s", h.Event, h.SessionID))
		return
	}
	// A late hook from an earlier turn must not end the current one.
	stale := h.PromptID != "" && p.prompt != "" && h.PromptID != p.prompt
	switch h.Event {
	case "PermissionRequest":
		var input any
		decodeLenient(h.ToolInput, &input)
		p.permN++
		id := fmt.Sprintf("perm-%d", p.permN)
		p.perms = append(p.perms, id)
		e.permission(id, claudeToolTitle(h.ToolName, input), "pending", "")
	case "PermissionDenied":
		p.settlePermsAs(e, "rejected", "auto mode")
	case "Stop":
		if !stale {
			p.endTurn(e, "end_turn", "")
		}
	case "StopFailure":
		if !stale {
			p.endTurn(e, stopReasonError, firstNonEmpty(h.ErrorMessage, h.ErrorType, h.Error, "stop failure"))
		}
	case "SessionEnd":
		p.endTurn(e, "cancelled", "")
		why := ""
		if h.Reason != "" {
			why = " (" + h.Reason + ")"
		}
		e.notice("info", "Claude session ended"+why)
	}
	// UserPromptSubmit, PostToolBatch, PostCompact and Notification are read
	// triggers for the observer; their content arrives in the transcript.
}

func (p *claudeParser) endTurn(e *emitter, reason, errMsg string) {
	if !p.turnOpen {
		return
	}
	p.turnOpen = false
	p.settlePerms(e)
	e.turnEnd(reason, errMsg)
}

func (p *claudeParser) settlePerms(e *emitter) { p.settlePermsAs(e, "resolved", "the Claude client") }

func (p *claudeParser) settlePermsAs(e *emitter, state, by string) {
	for _, id := range p.perms {
		e.permission(id, "", state, by)
	}
	p.perms = nil
}

// claudeResultText flattens tool_result content (a string or text blocks).
func claudeResultText(c json.RawMessage) string {
	var s string
	if json.Unmarshal(c, &s) == nil {
		return s
	}
	var blocks []claudeBlock
	decodeLenient(c, &blocks)
	var out []string
	for _, b := range blocks {
		if b.Type == blockText {
			out = append(out, b.Text)
		} else {
			out = append(out, "["+b.Type+"]")
		}
	}
	return strings.Join(out, "\n")
}

func claudeToolKind(name string) string {
	switch name {
	case "Bash", "BashOutput", "KillShell":
		return "execute"
	case "Edit", "MultiEdit", "Write", "NotebookEdit":
		return "edit"
	case "Read":
		return "read"
	case "Grep", "Glob":
		return "search"
	case "WebFetch", "WebSearch":
		return "fetch"
	}
	return toolKindOther
}

func claudeToolTitle(name string, input any) string {
	m, ok := input.(map[string]any)
	if !ok {
		return name
	}
	for _, k := range []string{"command", "file_path", "pattern", "url", "query", "description"} {
		if v, ok := m[k].(string); ok && v != "" {
			return name + ": " + oneLine(v)
		}
	}
	return name
}

func nonNull(b json.RawMessage) []byte {
	if len(b) == 0 {
		return []byte("null")
	}
	return b
}
