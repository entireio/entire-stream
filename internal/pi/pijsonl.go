package pi

// The Pi JSONL types the adapter reads, copied from entireio/cli's
// internal/transcript/pijsonl at 57169fdbde ("internalize Pi JSONL
// parsing"), which made the package internal to the CLI. Only what the
// adapter uses is copied, unexported; keep it in step with the CLI by hand.

import "encoding/json"

// entryTypeMessage is the JSONL type value of conversational entries.
const entryTypeMessage = "message"

// Role values of piMessage.Role.
const (
	roleUser       = "user"
	roleAssistant  = "assistant"
	roleToolResult = "toolResult"
)

// contentTypeText is the content-block type value of text blocks.
const contentTypeText = "text"

// piEntry is the outer shell of one Pi JSONL line.
type piEntry struct {
	Type      string    `json:"type"`
	ID        string    `json:"id"`
	Timestamp string    `json:"timestamp"`
	Message   piMessage `json:"message"`
}

// piMessage is the inner message object of entries with type "message".
type piMessage struct {
	Role       string          `json:"role"`
	Content    json.RawMessage `json:"content"`
	Usage      *piUsage        `json:"usage,omitempty"`
	Model      string          `json:"model,omitempty"`
	StopReason string          `json:"stopReason,omitempty"`
	ToolCallID string          `json:"toolCallId,omitempty"`
	ToolName   string          `json:"toolName,omitempty"`
	IsError    bool            `json:"isError,omitempty"`
}

// piUsage mirrors pi-ai's Usage (the token counts the adapter reads).
type piUsage struct {
	Input  int `json:"input"`
	Output int `json:"output"`
}

// piContentItem is one element of a Pi message's content array.
type piContentItem struct {
	Type      string          `json:"type"`
	Text      string          `json:"text,omitempty"`
	Name      string          `json:"name,omitempty"`
	ID        string          `json:"id,omitempty"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
}

// decodeStringContent is the string when content is a plain string, or ""
// when it is a JSON array (to decode as []piContentItem).
func decodeStringContent(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	return ""
}
