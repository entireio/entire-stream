package stream

// Client-side parsing of Codex app-server items (0.162.0 schema) into the
// ACP updates main's viewer renders: message/thought chunks keyed by the
// item ID, tool calls with their native input and final output, and
// subagent_spawned linking a child thread's session to its parent's.

import (
	"encoding/json"
	"fmt"
	"strings"
)

type object = map[string]any

const (
	updUserChunk      = "user_message_chunk"
	updAgentChunk     = "agent_message_chunk"
	updThought        = "agent_thought_chunk"
	updToolCall       = "tool_call"
	updToolUpdate     = "tool_call_update"
	statusProgress    = "in_progress"
	statusDone        = "completed"
	statusFailed      = "failed"
	statusInterrupted = "interrupted"
	fieldSessUpd      = "sessionUpdate"
	itemAgentMsg      = "agentMessage"
	itemUserMsg       = "userMessage"
	itemSubAgent      = "subAgentActivity"
	itemCollab        = "collabAgentToolCall"
	itemReasoning     = "reasoning"
	itemPlan          = "plan"
)

// codexItem is the union of ThreadItem fields we read.
type codexItem struct {
	Type    string          `json:"type"`
	ID      string          `json:"id"`
	Content json.RawMessage `json:"content"` // userMessage: inputs; reasoning: raw text parts
	Text    string          `json:"text"`
	Summary []string        `json:"summary"`
	Status  string          `json:"status"`

	Command        string `json:"command"`
	CommandActions []struct {
		Command string `json:"command"`
	} `json:"commandActions"`
	Cwd              string  `json:"cwd"`
	AggregatedOutput *string `json:"aggregatedOutput"`
	ExitCode         *int    `json:"exitCode"`
	DurationMs       *int64  `json:"durationMs"`

	Changes []struct {
		Path string          `json:"path"`
		Kind json.RawMessage `json:"kind"`
		Diff string          `json:"diff"`
	} `json:"changes"`

	Server       string          `json:"server"`
	Tool         string          `json:"tool"`
	Namespace    string          `json:"namespace"`
	Arguments    json.RawMessage `json:"arguments"`
	Result       json.RawMessage `json:"result"`
	Error        json.RawMessage `json:"error"`
	ContentItems json.RawMessage `json:"contentItems"`
	Success      *bool           `json:"success"`

	SenderThreadID    string          `json:"senderThreadId"`
	ReceiverThreadIDs []string        `json:"receiverThreadIds"`
	Prompt            *string         `json:"prompt"`
	Model             *string         `json:"model"`
	ReasoningEffort   json.RawMessage `json:"reasoningEffort"`
	AgentsStates      json.RawMessage `json:"agentsStates"`

	AgentThreadID string `json:"agentThreadId"`
	AgentPath     string `json:"agentPath"`
	Kind          string `json:"kind"`

	Query     string          `json:"query"`
	Action    json.RawMessage `json:"action"`
	Path      string          `json:"path"`
	Review    string          `json:"review"`
	Name      string          `json:"name"`
	Output    json.RawMessage `json:"output"`
	Fragments json.RawMessage `json:"fragments"`
	SavedPath json.RawMessage `json:"savedPath"`
}

// isTextItem reports items rendered as chunks rather than tool calls.
func isTextItem(typ string) bool {
	switch typ {
	case itemUserMsg, itemAgentMsg, itemReasoning, itemPlan:
		return true
	}
	return false
}

func chunk(kind, text, messageID string) object {
	u := object{fieldSessUpd: kind, fieldContent: object{fieldType: fieldText, fieldText: text}}
	if messageID != "" {
		u["messageId"] = messageID
	}
	return u
}

// textUpdates renders a whole text item.
func textUpdates(it codexItem) []object {
	switch it.Type {
	case itemUserMsg:
		var parts []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		decodeLenient(it.Content, &parts)
		var out []object
		for _, p := range parts {
			text := p.Text
			if p.Type != fieldText {
				text = "[" + p.Type + " omitted by observer]"
			}
			out = append(out, chunk(updUserChunk, text, it.ID))
		}
		return out
	case itemAgentMsg, itemPlan:
		if it.Text == "" {
			return nil
		}
		return []object{chunk(updAgentChunk, it.Text, it.ID)}
	case itemReasoning:
		// Only what Codex exposes: the summary, else plain reasoning text.
		text := strings.Join(it.Summary, "\n\n")
		if text == "" {
			var raw []string
			decodeLenient(it.Content, &raw)
			text = strings.Join(raw, "\n\n")
		}
		if text == "" {
			return nil
		}
		return []object{chunk(updThought, text, "")}
	}
	return nil
}

// itemText is the text a text item renders as (all its chunks joined).
func itemText(it codexItem) string {
	var b strings.Builder
	for _, u := range textUpdates(it) {
		if c, ok := u[fieldContent].(object); ok {
			if s, ok := c[fieldText].(string); ok {
				b.WriteString(s)
			}
		}
	}
	return b.String()
}

// textKind is the chunk kind a text item renders as.
func textKind(typ string) string {
	switch typ {
	case itemUserMsg:
		return updUserChunk
	case itemReasoning:
		return updThought
	}
	return updAgentChunk
}

// toolStart is the tool_call announcing a tool item (status in progress
// unless final is set, for an item first seen complete).
func toolStart(it codexItem) object {
	title, kind, input := toolShape(it)
	u := object{fieldSessUpd: updToolCall, fieldToolCallID: it.ID, fieldTitle: title, "kind": kind, fieldStatus: statusProgress}
	if input != nil {
		u["rawInput"] = input
	}
	return u
}

// toolFinish is the tool_call_update with a tool item's final state.
func toolFinish(it codexItem) object {
	status, output, text := toolResult(it)
	u := object{fieldSessUpd: updToolUpdate, fieldToolCallID: it.ID, fieldStatus: status}
	if output != nil {
		u["rawOutput"] = output
	}
	if text != "" {
		u[fieldContent] = []object{{fieldType: fieldContent, fieldContent: object{fieldType: fieldText, fieldText: text}}}
	}
	if it.Type == itemCollab {
		// Codex fills a collab call's children, model and effort only on
		// completion: send the final input too.
		_, _, input := toolShape(it)
		u["rawInput"] = input
	}
	return u
}

// toolShape is a tool item's title, ACP kind and native input.
func toolShape(it codexItem) (title, kind string, input any) {
	switch it.Type {
	case "commandExecution":
		cmd := it.Command
		if len(it.CommandActions) > 0 && it.CommandActions[0].Command != "" {
			cmd = it.CommandActions[0].Command
		}
		return cmd, "execute", object{"command": it.Command, "cwd": it.Cwd}
	case "fileChange":
		var paths []string
		for _, c := range it.Changes {
			paths = append(paths, c.Path)
		}
		return "edit " + strings.Join(paths, ", "), "edit", object{"changes": it.Changes}
	case "mcpToolCall":
		return it.Server + "/" + it.Tool, kindOther, it.Arguments
	case "dynamicToolCall":
		return strings.TrimPrefix(it.Namespace+"."+it.Tool, "."), kindOther, it.Arguments
	case itemCollab:
		return "collab " + it.Tool, kindOther, object{"tool": it.Tool, "senderThreadId": it.SenderThreadID,
			"receiverThreadIds": it.ReceiverThreadIDs, "prompt": it.Prompt, "model": it.Model, "reasoningEffort": it.ReasoningEffort}
	case itemSubAgent:
		title = "subagent " + it.Kind + " " + it.AgentPath
		if it.Kind == "started" {
			title = "spawn_agent " + it.AgentPath
		}
		return title, kindOther, object{"agentThreadId": it.AgentThreadID, "agentPath": it.AgentPath, "model": it.Model, "reasoningEffort": it.ReasoningEffort}
	case "webSearch":
		return "web search " + it.Query, "fetch", object{"query": it.Query, "action": it.Action}
	case "imageView":
		return "view image " + it.Path, "read", object{"path": it.Path}
	case "functionCallOutput":
		return strings.TrimPrefix(it.Namespace+"."+it.Name, "."), kindOther, nil
	case "hookPrompt":
		return "hook prompt", kindOther, it.Fragments
	case "enteredReviewMode", "exitedReviewMode":
		return it.Type, kindOther, object{"review": it.Review}
	case "contextCompaction":
		return "context compaction", kindOther, nil
	}
	return it.Type, kindOther, nil
}

// toolResult is a finished tool item's ACP status, raw output and text.
func toolResult(it codexItem) (status string, output any, text string) {
	status = statusDone
	switch it.Status {
	case statusFailed, "declined", statusInterrupted:
		status = statusFailed
	case codexInProgress:
		status = statusProgress
	}
	switch it.Type {
	case "commandExecution":
		if it.ExitCode != nil && *it.ExitCode != 0 {
			status = statusFailed
		}
		if it.AggregatedOutput != nil {
			text = *it.AggregatedOutput
		}
		return status, object{"exitCode": it.ExitCode, "durationMs": it.DurationMs, fieldStatus: it.Status}, text
	case "fileChange":
		var diffs []string
		for _, c := range it.Changes {
			diffs = append(diffs, c.Diff)
		}
		return status, object{fieldStatus: it.Status}, strings.Join(diffs, "\n")
	case "mcpToolCall":
		if len(it.Error) > 0 && string(it.Error) != "null" {
			return statusFailed, it.Error, errorMessage(it.Error)
		}
		return status, it.Result, contentText(it.Result, fieldContent)
	case "dynamicToolCall":
		if it.Success != nil && !*it.Success {
			status = statusFailed
		}
		return status, it.ContentItems, contentText(it.ContentItems, "")
	case itemCollab:
		return status, object{"agentsStates": it.AgentsStates, fieldStatus: it.Status}, ""
	case "functionCallOutput":
		var s string
		if json.Unmarshal(it.Output, &s) == nil {
			return status, nil, s
		}
		return status, it.Output, contentText(it.Output, "")
	case "imageGeneration":
		return status, object{"savedPath": it.SavedPath, fieldStatus: it.Status}, ""
	}
	return status, nil, ""
}

// contentText joins the text parts of an MCP-style content list (under key
// field of an object, or the list itself when field is "").
func contentText(raw json.RawMessage, field string) string {
	if field != "" {
		var o map[string]json.RawMessage
		decodeLenient(raw, &o)
		raw = o[field]
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	decodeLenient(raw, &parts)
	var out []string
	for _, p := range parts {
		if p.Text != "" {
			out = append(out, p.Text)
		}
	}
	return strings.Join(out, "\n")
}

func errorMessage(raw json.RawMessage) string {
	var e struct {
		Message string `json:"message"`
	}
	decodeLenient(raw, &e)
	return e.Message
}

// spawned links a child thread's session to its parent's, as main's
// server and viewer expect. Codex 0.162.0 sends the spawn task encrypted,
// so it is labelled unavailable rather than invented.
func spawned(child, path string) object {
	return object{fieldSessUpd: "subagent_spawned", fieldSubagentSession: child, fieldName: firstNonEmpty(path, child),
		"task": "(task prompt not exposed by Codex)"}
}

// turnEnd is main's turn-end event for a finished Codex turn status.
func turnEnd(status string) map[string]any {
	reason := "end_turn"
	switch status {
	case statusInterrupted:
		reason = "cancelled"
	case statusFailed:
		reason = "error"
	}
	return infoEvent("turnEnd", object{"stopReason": reason})
}

// errorCall shows a Codex error notification as a failed call.
func errorCall(id, message string) object {
	return object{fieldSessUpd: updToolCall, fieldToolCallID: id, fieldTitle: "Codex error: " + oneLine(message, 120), "kind": kindOther,
		fieldStatus: statusFailed, "rawOutput": object{"message": message}}
}

// preview is a short description of an update for the status screen.
func preview(u object) string {
	if c, ok := u[fieldContent].(object); ok {
		if s, ok := c[fieldText].(string); ok {
			return s
		}
	}
	var first any
	switch list := u[fieldContent].(type) {
	case []object:
		if len(list) > 0 {
			first = list[0]
		}
	case []any: // decoded JSON
		if len(list) > 0 {
			first = list[0]
		}
	}
	if c, ok := first.(object); ok {
		if inner, ok := c[fieldContent].(object); ok {
			if s, ok := inner[fieldText].(string); ok {
				return s
			}
		}
	}
	if s, ok := u[fieldState].(string); ok {
		return s
	}
	if m, ok := u["_meta"].(map[string]any); ok {
		if e, ok := m["entire"].(object); ok {
			for k, v := range e {
				return k + " " + oneLine(fmt.Sprint(v), 60)
			}
		}
	}
	if s, ok := u[fieldTitle].(string); ok {
		return s
	}
	if s, ok := u[fieldName].(string); ok {
		return s
	}
	return fmt.Sprint(u[fieldStatus])
}
