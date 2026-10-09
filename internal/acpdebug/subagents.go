package acpdebug

import (
	"bytes"
	"encoding/json"
	"sort"
)

// Subagent recognition: which tool calls launch a subagent, and which calls
// belong to one, read from each agent's own ACP shapes. Pure functions: the
// tracker owns the task records (tasks.go).

// claudeCode is the Claude adapter's _meta.claudeCode on a tool call.
type claudeCode struct {
	ToolName        string          `json:"toolName"`
	ParentToolUseID string          `json:"parentToolUseId"`
	ToolResponse    json.RawMessage `json:"toolResponse"`
}

func claudeCodeOf(u update) claudeCode {
	var cc claudeCode
	if raw := u.Meta["claudeCode"]; len(raw) > 0 {
		if err := json.Unmarshal(raw, &cc); err != nil {
			return claudeCode{}
		}
	}
	return cc
}

// delegation is the input fields agents use for a subagent launch.
type delegation struct {
	SubagentType  json.RawMessage `json:"subagent_type"` // Claude, OpenCode
	SubagentType2 json.RawMessage `json:"subagentType"`  // Cursor: {"unspecified":{}}
	AgentType     string          `json:"agent_type"`    // Copilot
	Description   string          `json:"description"`
	Prompt        string          `json:"prompt"`
	ToolName      string          `json:"_toolName"` // Cursor
}

func delegationOf(raw json.RawMessage) delegation {
	var d delegation
	if len(bytes.TrimSpace(raw)) == 0 || bytes.TrimSpace(raw)[0] != '{' {
		return d
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		return delegation{}
	}
	return d
}

// typeName reads a subagent type given as a string, or as an object whose
// single (first, sorted) key names it (Cursor's {"unspecified":{}}).
func typeName(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var m map[string]json.RawMessage
	if json.Unmarshal(raw, &m) != nil || len(m) == 0 {
		return ""
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys[0]
}

func (d delegation) typ() string {
	if t := typeName(d.SubagentType); t != "" {
		return t
	}
	if t := typeName(d.SubagentType2); t != "" {
		return t
	}
	return d.AgentType
}

// Recognizer names (task.agent), and the update kinds and content type the
// recognizers read.
const (
	agentClaude   = "claude"
	agentNamed    = "named"
	agentAir      = "air"
	agentOpenCode = "opencode"
	agentCursor   = "cursor"
	agentCopilot  = "copilot"
	agentGuess    = "guess"

	updToolCall       = "tool_call"
	updToolCallUpdate = "tool_call_update"
	contentText       = "text"
	// Tool call statuses (named call*: relay_fix_test.go already has
	// toolCompleted/toolPending message constants).
	callPending   = "pending"
	callCompleted = "completed"
	callFailed    = "failed"
)

// isLaunch reports whether u is (part of) a tool call that launches a
// subagent, and which recognizer matched. Stateless: the log label uses it.
func isLaunch(u update) (agent string, ok bool) {
	if u.Kind != updToolCall && u.Kind != updToolCallUpdate {
		return "", false
	}
	cc := claudeCodeOf(u)
	switch {
	case cc.ToolName == "Agent" || cc.ToolName == "Task":
		return agentClaude, true
	case u.Name == "Agent" || u.Name == "Task":
		return agentNamed, true
	case u.air().Subagent:
		return agentAir, true
	case u.Title == "task" && u.ToolKind == "think":
		return agentOpenCode, true
	}
	d := delegationOf(u.RawInput)
	switch {
	case d.ToolName == "task":
		return agentCursor, true
	case d.AgentType != "":
		return agentCopilot, true
	case d.Prompt != "" && (typeName(d.SubagentType) != "" || typeName(d.SubagentType2) != ""):
		return agentGuess, true
	}
	return "", false
}
