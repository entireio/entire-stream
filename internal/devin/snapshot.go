package devin

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/entireio/cli/transcript"
)

// The roles of Devin's messages. A system message is left out: it holds
// Devin's own prompt and the user's rules and skills, not conversation.
const (
	roleUser      = "user"
	roleAssistant = "assistant"
	roleTool      = "tool"
)

// snapshot is one message of the conversation as a session log's line holds
// it, with the results of its tool calls so far.
type snapshot struct {
	ID    string                `json:"id"`
	Role  string                `json:"role"` // roleUser or roleAssistant
	TS    string                `json:"ts,omitempty"`
	Text  string                `json:"text,omitempty"`
	Tools []toolCall            `json:"tools,omitempty"`
	Usage *transcript.CallUsage `json:"usage,omitempty"`

	// hidden: not shown, but where a turn begins or can't be told.
	hidden bool
	// earlier: only an earlier run's log shows it belongs here (belonging).
	earlier bool
}

// toolCall is one tool call of an assistant message; Result is nil until
// Devin stored it. It is encoded as a transcript's tool_use block.
type toolCall struct {
	Type   string                 `json:"type"`
	ID     string                 `json:"id"`
	Name   string                 `json:"name"`
	Input  json.RawMessage        `json:"input,omitempty"`
	Result *transcript.ToolResult `json:"result,omitempty"`
}

// chatMessage is what this package reads of a stored message.
type chatMessage struct {
	ID         string          `json:"message_id"`
	Role       string          `json:"role"`
	Content    json.RawMessage `json:"content"`
	ToolCallID string          `json:"tool_call_id"`
	ToolCalls  []struct {
		ID        string          `json:"id"`
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	} `json:"tool_calls"`
	Metadata struct {
		IsUserInput bool   `json:"is_user_input"`
		CreatedAt   string `json:"created_at"`
		Model       string `json:"generation_model"`
		Metrics     *struct {
			Input      int64 `json:"input_tokens"` // without the cache's
			Output     int64 `json:"output_tokens"`
			CacheRead  int64 `json:"cache_read_tokens"`
			CacheWrite int64 `json:"cache_creation_tokens"`
		} `json:"metrics"`
		Extensions struct {
			Result struct {
				Success *bool `json:"success"`
			} `json:"chisel/tool_result_meta"`
		} `json:"extensions"`
	} `json:"metadata"`
}

// snapshots are the messages of a conversation (forest.conversation) a stream
// shows, in order. missing is whether it lacks some: a message that can't be
// read, or those before a compaction whose summary, which it then starts
// with, doesn't say where they are. Devin's thinking is left
// out, as the CLI leaves out other agents', and so is a user message the
// user did not write (a compaction's summary: the messages themselves are
// there). A prompt without text (an image alone) and a message that can't be
// read are there as hidden ones, for belonging.
func snapshots(messages []node) (shown []snapshot, missing bool) {
	type place struct{ message, tool int }
	open := map[string]place{} // calls without a result, by ID; the last one of an ID
	seen := map[string]int{}
	first := true // no user's or assistant's message yet
	for _, n := range messages {
		var m chatMessage
		if json.Unmarshal(n.message, &m) != nil {
			missing = true
			shown = append(shown, snapshot{Role: roleUser, hidden: true}) // maybe another turn's prompt
			continue
		}
		text := contentText(m.Content)
		s := snapshot{ID: m.ID, Role: m.Role, TS: m.Metadata.CreatedAt, Text: text}
		switch m.Role {
		case roleUser:
			if !m.Metadata.IsUserInput {
				missing = missing || first && n.summarizedFrom == nil
				first = false
				continue
			}
			s.hidden = text == "" // an image alone
		case roleAssistant:
			for i, c := range m.ToolCalls {
				open[c.ID] = place{len(shown), i}
				s.Tools = append(s.Tools, toolCall{Type: transcript.ContentTypeToolUse, ID: c.ID, Name: c.Name, Input: c.Arguments})
			}
			if u := m.Metadata.Metrics; u != nil {
				s.Usage = &transcript.CallUsage{
					Model: m.Metadata.Model, InputTokens: u.Input, OutputTokens: u.Output,
					CacheReadTokens: u.CacheRead, CacheWriteTokens: u.CacheWrite,
				}
			}
		case roleTool:
			if p, ok := open[m.ToolCallID]; ok {
				delete(open, m.ToolCallID)
				shown[p.message].Tools[p.tool].Result = toolResult(shown[p.message].Tools[p.tool].Name, text, m.Metadata.Extensions.Result.Success)
			}
			continue
		default:
			continue
		}
		if s.ID == "" {
			// Row IDs change on a resume: an ID made from the message
			// doesn't. Two alike are still two.
			sum := sha256.Sum256(n.message)
			s.ID = "sha256-" + hex.EncodeToString(sum[:8])
			if seen[s.ID]++; seen[s.ID] > 1 {
				s.ID = fmt.Sprintf("%s-%d", s.ID, seen[s.ID])
			}
		}
		first = false
		shown = append(shown, s)
	}
	return shown, missing
}

// shellResult is the text Devin stores for a shell command: a heading, the
// output and, once the command ended, its exit code.
var shellResult = regexp.MustCompile(`(?s)\AOutput from command in shell [^\n]*:\n.*\nExit code: (-?\d+)\s*\z`)

// shellTool is the tool Devin runs shell commands with. Any other's text (a
// file it read) may look like a shellResult.
const shellTool = "exec"

// toolResult is the result of tool: its text as Devin stores it. It failed
// when Devin says so (success), or its command's exit code does.
func toolResult(tool, text string, success *bool) *transcript.ToolResult {
	r := &transcript.ToolResult{Output: text, Status: transcript.ToolStatusSuccess}
	if m := shellResult.FindStringSubmatch(text); m != nil && tool == shellTool {
		if code, err := strconv.Atoi(m[1]); err == nil {
			r.ExitCode = &code
		}
	}
	if success != nil && !*success || r.ExitCode != nil && *r.ExitCode != 0 {
		r.Status = transcript.ToolStatusError
	}
	return r
}

// contentText is a message's text: its content is a string or a list of
// parts, some with text.
func contentText(content json.RawMessage) string {
	var text string
	if json.Unmarshal(content, &text) == nil {
		return text
	}
	var parts []struct {
		Text string `json:"text"`
	}
	if json.Unmarshal(content, &parts) != nil {
		return ""
	}
	var b strings.Builder
	for _, p := range parts {
		b.WriteString(p.Text)
	}
	return b.String()
}
