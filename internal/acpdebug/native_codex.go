package acpdebug

// Codex app-server notifications (as received from the shared daemon by an
// observer) → ACP updates. Agent text streams as item/agentMessage/delta and
// is reconciled with item/completed, so an answer is shown once; tool items
// become tool calls keyed by their item id.

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

type codexParser struct {
	thread  string
	emitted map[string]string // agentMessage item id → text already shown
	tools   map[string]bool   // tool item ids announced, still open
	waiting map[string]string // pending server request id → item id
}

func newCodexParser(thread string) codexParser {
	return codexParser{thread: thread, emitted: map[string]string{}, tools: map[string]bool{}, waiting: map[string]string{}}
}

// codexMsg is a native daemon message: a notification, or a server request.
type codexMsg struct {
	ID          json.RawMessage `json:"id"`
	Method      string          `json:"method"`
	Params      json.RawMessage `json:"params"`
	EmittedAtMs int64           `json:"emittedAtMs"`
}

type codexItem struct {
	Type             string          `json:"type"`
	ID               string          `json:"id"`
	Text             string          `json:"text"`
	Content          json.RawMessage `json:"content"`
	Command          string          `json:"command"`
	Cwd              string          `json:"cwd"`
	Status           string          `json:"status"`
	ExitCode         *int            `json:"exitCode"`
	AggregatedOutput *string         `json:"aggregatedOutput"`
	Changes          json.RawMessage `json:"changes"`
	Server           string          `json:"server"`
	Tool             string          `json:"tool"`
	Arguments        json.RawMessage `json:"arguments"`
	Result           json.RawMessage `json:"result"`
	Error            json.RawMessage `json:"error"`
	Query            string          `json:"query"`
	Summary          []string        `json:"summary"`
}

func (p *codexParser) handle(e *emitter, rec nativeRecord) {
	var m codexMsg
	if json.Unmarshal(rec.Payload, &m) != nil || m.Method == "" {
		e.unsupported("codex payload without a method")
		return
	}
	var params struct {
		ThreadID  string          `json:"threadId"`
		TurnID    string          `json:"turnId"`
		ItemID    string          `json:"itemId"`
		Delta     string          `json:"delta"`
		Item      codexItem       `json:"item"`
		RequestID json.RawMessage `json:"requestId"`
		Command   string          `json:"command"`
		Reason    string          `json:"reason"`
		Turn      struct {
			ID     string `json:"id"`
			Status string `json:"status"`
			Error  *struct {
				Message string `json:"message"`
			} `json:"error"`
		} `json:"turn"`
	}
	decodeLenient(m.Params, &params)
	// The observer filters by thread; anything else here is a bug worth seeing.
	if params.ThreadID != "" && params.ThreadID != p.thread {
		e.notice("warning", fmt.Sprintf("dropped %s for another thread %s", m.Method, params.ThreadID))
		return
	}
	ts := ""
	if m.EmittedAtMs > 0 {
		ts = time.UnixMilli(m.EmittedAtMs).UTC().Format(time.RFC3339Nano)
	}

	if rec.Kind == "codex.serverRequest" {
		// An approval or input request the user's own Codex client answers.
		id := string(m.ID)
		item := firstNonEmpty(params.ItemID, "request-"+id)
		p.waiting[id] = item
		title := m.Method
		switch {
		case params.Command != "":
			title = "run " + codexCommand(params.Command)
		case strings.Contains(m.Method, "fileChange"):
			title = "apply file changes"
		}
		if params.Reason != "" {
			title += " — " + params.Reason
		}
		e.permission(item, title, "pending", "")
		return
	}

	switch m.Method {
	case "item/agentMessage/delta":
		p.emitted[params.ItemID] += params.Delta
		e.agentText(params.ItemID, params.Delta, ts)
	case "item/started":
		p.itemStarted(e, params.Item, ts)
	case "item/completed":
		p.itemCompleted(e, params.Item, ts)
	case "serverRequest/resolved":
		id := string(params.RequestID)
		if item, ok := p.waiting[id]; ok {
			delete(p.waiting, id)
			e.permission(item, "", "resolved", "the Codex client")
		}
	case "turn/completed":
		for id := range p.tools { // a tool the turn ended without completing
			e.toolEnd(id, statusFailed, "turn ended before the tool completed", nil)
			delete(p.tools, id)
		}
		clear(p.emitted)
		switch params.Turn.Status {
		case statusCompleted:
			e.turnEnd("end_turn", "")
		case "interrupted":
			e.turnEnd("cancelled", "")
		default:
			msg := ""
			if params.Turn.Error != nil {
				msg = params.Turn.Error.Message
			}
			e.turnEnd(stopReasonError, firstNonEmpty(msg, "turn "+params.Turn.Status))
		}
	case methodCodexError:
		var er struct {
			Error struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		decodeLenient(m.Params, &er)
		e.notice(levelError, "Codex error: "+firstNonEmpty(er.Error.Message, string(m.Params)))
	case "thread/compacted":
		e.notice("info", "context compacted")
	}
	// Everything else (status flags, token usage, plan/diff updates, output
	// deltas, reasoning deltas) is state the observer shows, not chat content.
}

func (p *codexParser) itemStarted(e *emitter, it codexItem, ts string) {
	name, title, kind, input, ok := codexTool(it)
	if !ok || p.tools[it.ID] {
		return
	}
	p.tools[it.ID] = true
	e.toolStart(it.ID, name, title, kind, input, ts)
}

func (p *codexParser) itemCompleted(e *emitter, it codexItem, ts string) {
	switch it.Type {
	case "userMessage":
		e.userText(it.ID, codexUserText(it.Content), ts)
		return
	case "agentMessage":
		// Show what the deltas did not: all of it without deltas, the rest
		// when the completed text extends them, nothing when they disagree.
		shown := p.emitted[it.ID]
		delete(p.emitted, it.ID)
		switch {
		case strings.HasPrefix(it.Text, shown):
			e.agentText(it.ID, it.Text[len(shown):], ts)
		default:
			e.notice("warning", fmt.Sprintf("agent message %s: completed text differs from its streamed deltas; keeping the streamed text", it.ID))
		}
		return
	case "reasoning":
		e.thought(strings.Join(it.Summary, "\n\n"))
		return
	}
	name, title, kind, input, ok := codexTool(it)
	if !ok {
		e.unsupported("codex item type " + it.Type)
		return
	}
	if !p.tools[it.ID] { // completed without a start (e.g. declined at once)
		e.toolStart(it.ID, name, title, kind, input, ts)
	}
	delete(p.tools, it.ID)
	status, output, raw := codexToolResult(it)
	e.toolEnd(it.ID, status, output, raw)
}

// codexTool describes a tool-like item: its name, title, ACP kind and input.
func codexTool(it codexItem) (name, title, kind string, input any, ok bool) {
	switch it.Type {
	case "commandExecution":
		return "shell", codexCommand(it.Command), "execute", map[string]any{"command": it.Command, "cwd": it.Cwd}, true
	case "fileChange":
		var ch []struct {
			Path string `json:"path"`
		}
		decodeLenient(it.Changes, &ch)
		var paths []string
		for _, c := range ch {
			paths = append(paths, c.Path)
		}
		return "apply_patch", "edit " + strings.Join(paths, ", "), "edit", map[string]any{"changes": it.Changes}, true
	case "mcpToolCall":
		return it.Server + "." + it.Tool, it.Server + " · " + it.Tool, toolKindOther, map[string]any{"arguments": it.Arguments}, true
	case "webSearch":
		return "web_search", "search " + it.Query, "fetch", map[string]any{"query": it.Query}, true
	case "dynamicToolCall", "collabAgentToolCall", "imageView", "imageGeneration":
		return it.Type, it.Type, toolKindOther, map[string]any{"item": it.Type}, true
	}
	return "", "", "", nil, false
}

// codexToolResult maps a completed tool item to an ACP status and output.
func codexToolResult(it codexItem) (status, output string, raw any) {
	status = statusCompleted
	switch it.Status {
	case statusFailed, "declined":
		status = statusFailed
	}
	if it.ExitCode != nil && *it.ExitCode != 0 {
		status = statusFailed
	}
	if it.AggregatedOutput != nil {
		output = *it.AggregatedOutput
	}
	switch it.Type {
	case "commandExecution":
		if it.Status == "declined" {
			output = "declined by the user"
		}
		return status, output, map[string]any{fieldStatus: it.Status, "exitCode": it.ExitCode, "output": output}
	case "fileChange":
		return status, codexDiffs(it.Changes), map[string]any{fieldStatus: it.Status}
	case "mcpToolCall":
		if len(it.Error) > 0 && string(it.Error) != "null" {
			return statusFailed, string(it.Error), map[string]any{fieldStatus: it.Status, fieldError: it.Error}
		}
		return status, string(it.Result), map[string]any{fieldStatus: it.Status, "result": it.Result}
	}
	return status, output, map[string]any{fieldStatus: it.Status}
}

func codexDiffs(changes json.RawMessage) string {
	var ch []struct {
		Path string `json:"path"`
		Diff string `json:"diff"`
	}
	decodeLenient(changes, &ch)
	var b strings.Builder
	for _, c := range ch {
		b.WriteString(c.Path + "\n" + c.Diff + "\n")
	}
	return b.String()
}

// codexCommand unwraps `/bin/zsh -lc '…'` to the command the model ran.
func codexCommand(cmd string) string {
	for _, sh := range []string{"/bin/zsh -lc ", "/bin/bash -lc ", "bash -lc ", "zsh -lc ", "/bin/sh -c "} {
		if rest, ok := strings.CutPrefix(cmd, sh); ok && len(rest) >= 2 {
			if q := rest[0]; (q == '\'' || q == '"') && rest[len(rest)-1] == q {
				return rest[1 : len(rest)-1]
			}
			return rest
		}
	}
	return cmd
}

// codexUserText joins a user message's text parts; other parts become
// placeholders.
func codexUserText(content json.RawMessage) string {
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
		Path string `json:"path"`
	}
	decodeLenient(content, &parts)
	var out []string
	for _, c := range parts {
		switch c.Type {
		case blockText:
			out = append(out, c.Text)
		case "localImage", blockImage:
			out = append(out, strings.TrimSpace("[image "+c.Path)+"]")
		default:
			out = append(out, "["+c.Type+"]")
		}
	}
	return strings.Join(out, "\n")
}
