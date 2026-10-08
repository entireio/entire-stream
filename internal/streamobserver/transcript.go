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
const fieldType = "type"

// decodeLine translates only conversational records. Unknown records (progress,
// file snapshots, hook output) deliberately do not become conversation text.
func decodeLine(line []byte) ([]object, error) {
	var rec struct {
		Type    string `json:"type"`
		IsMeta  bool   `json:"isMeta"`
		Message struct {
			Content json.RawMessage `json:"content"`
		} `json:"message"`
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
			updates = append(updates, u)
		case "image":
			updates = append(updates, textUpdate(kind, "[image omitted by observer]"))
		}
	}
	return updates, nil
}

func textUpdate(kind, text string) object {
	return object{fieldSessionUpdate: kind, fieldContent: object{fieldType: contentText, "text": text}}
}

func infoEvent(name string, value any) object {
	return object{fieldSessionUpdate: "session_info_update", "_meta": object{"entire": object{name: value}}}
}
