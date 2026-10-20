// Package streamobserver mirrors opt-in Claude sessions to a local ACP debug
// endpoint. It never sends instructions or permission decisions to an agent.
package streamobserver

import (
	"encoding/json"
	"fmt"
)

type object = map[string]any

const roleAssistant = "assistant"
const roleUser = "user"
const contentText = "text"
const fieldSessionUpdate = "sessionUpdate"
const fieldContent = "content"
const fieldJSONRPC = "jsonrpc"
const fieldMethod = "method"
const fieldParams = "params"
const fieldSessionID = "sessionId"
const fieldSession = "session"
const fieldType = "type"
const fieldStatus = "status"
const fieldText = "text"
const fieldToolCallID = "toolCallId"
const fieldKind = "kind"
const fieldName = "name"
const fieldState = "state"
const contentThinking = "thinking"
const statusInProgress = "in_progress"
const statusCompleted = "completed"
const stopError = "error"
const updateToolCallUpdate = "tool_call_update"

// setEntireMeta sets _meta.entire[key], keeping other _meta fields.
func setEntireMeta(u object, key string, value any) {
	meta, ok := u["_meta"].(object)
	if !ok {
		meta = object{}
		u["_meta"] = meta
	}
	entire, ok := meta["entire"].(object)
	if !ok {
		entire = object{}
		meta["entire"] = entire
	}
	entire[key] = value
}

// decodeLine translates only conversational records. Unknown records (progress,
// file snapshots, hook output) deliberately do not become conversation text.
func decodeLine(line []byte) ([]object, error) {
	var rec struct {
		Type    string `json:"type"`
		IsMeta  bool   `json:"isMeta"`
		Message struct {
			Content json.RawMessage `json:"content"`
		} `json:"message"`
		ToolUseResult json.RawMessage `json:"toolUseResult"`
	}
	if err := json.Unmarshal(line, &rec); err != nil {
		return nil, fmt.Errorf("decode transcript record: %w", err)
	}
	if rec.IsMeta || (rec.Type != roleUser && rec.Type != roleAssistant) {
		return nil, nil
	}
	kind := "agent_message_chunk"
	if rec.Type == roleUser {
		kind = "user_message_chunk"
	}
	var text string
	if json.Unmarshal(rec.Message.Content, &text) == nil {
		return []object{textUpdate(kind, text)}, nil
	}
	var blocks []struct {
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
	if err := json.Unmarshal(rec.Message.Content, &blocks); err != nil {
		return nil, fmt.Errorf("decode content blocks: %w", err)
	}
	var updates []object
	results := 0
	for _, b := range blocks {
		if b.Type == "tool_result" {
			results++
		}
	}
	for _, b := range blocks {
		switch b.Type {
		case contentText:
			updates = append(updates, textUpdate(kind, b.Text))
		case "thinking":
			if rec.Type == roleAssistant {
				updates = append(updates, textUpdate("agent_thought_chunk", b.Thinking))
			}
		case "tool_use":
			if b.ID == "" || rec.Type != roleAssistant {
				continue
			}
			u := object{fieldSessionUpdate: "tool_call", "toolCallId": b.ID, "title": b.Name, "kind": "other", "status": "in_progress"}
			if len(b.Input) > 0 {
				u["rawInput"] = b.Input
			}
			updates = append(updates, u)
		case "tool_result":
			if b.ToolUseID == "" || rec.Type != roleUser {
				continue
			}
			status := "completed"
			if b.IsError {
				status = "failed"
			}
			u := object{fieldSessionUpdate: "tool_call_update", "toolCallId": b.ToolUseID, "status": status}
			if len(b.Content) > 0 {
				u["rawOutput"] = b.Content
				var output string
				if json.Unmarshal(b.Content, &output) != nil {
					output = string(b.Content)
				}
				u[fieldContent] = []object{{fieldType: fieldContent, fieldContent: object{fieldType: contentText, "text": output}}}
			}
			if results == 1 {
				if resp := agentResponse(rec.ToolUseResult); resp != nil {
					u["_meta"] = object{"claudeCode": object{"toolResponse": resp}}
				}
			}
			updates = append(updates, u)
		case "image":
			updates = append(updates, textUpdate(kind, "[image omitted by observer]"))
		}
	}
	return updates, nil
}

// lineModel is an assistant record's model, or "" (Claude marks its own
// notices "<synthetic>").
func lineModel(line []byte) string {
	var rec struct {
		Type    string `json:"type"`
		Message struct {
			Model string `json:"model"`
		} `json:"message"`
	}
	if json.Unmarshal(line, &rec) != nil || rec.Type != roleAssistant || rec.Message.Model == "<synthetic>" {
		return ""
	}
	return rec.Message.Model
}

// modelInfo announces the session's model as ACP's session/new response
// would (models.currentModelId), in the agent info the debug server reads.
func modelInfo(model string) object {
	return infoEvent("agent", object{fieldSession: object{"models": object{"currentModelId": model}}})
}

// agentResponse is the Agent tool's own record of a subagent run (the
// record's toolUseResult), in the shape Claude's ACP adapter sends as
// _meta.claudeCode.toolResponse: the subagent's id, type and launch status,
// and its totals. Only those fields: other tools' results can hold file
// contents. Recent Claude Code puts them nowhere in a foreground run's
// result text.
func agentResponse(raw json.RawMessage) object {
	var r map[string]json.RawMessage
	var id string
	if json.Unmarshal(raw, &r) != nil || json.Unmarshal(r["agentId"], &id) != nil || id == "" {
		return nil
	}
	out := pick(r, "agentId", "agentType", "status", "totalTokens", "totalDurationMs", "totalToolUseCount")
	var usage map[string]json.RawMessage
	if json.Unmarshal(r["usage"], &usage) == nil {
		if u := pick(usage, "input_tokens", "output_tokens", "cache_read_input_tokens", "cache_creation_input_tokens", "output_tokens_details"); len(u) > 0 {
			out["usage"] = u
		}
	}
	return out
}

// pick copies the named fields of m that are present.
func pick(m map[string]json.RawMessage, keys ...string) object {
	out := object{}
	for _, k := range keys {
		if v, ok := m[k]; ok {
			out[k] = v
		}
	}
	return out
}

func textUpdate(kind, text string) object {
	return object{fieldSessionUpdate: kind, fieldContent: object{fieldType: contentText, "text": text}}
}

func infoEvent(name string, value any) object {
	return object{fieldSessionUpdate: "session_info_update", "_meta": object{"entire": object{name: value}}}
}
