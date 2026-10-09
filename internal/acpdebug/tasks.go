package acpdebug

import "time"

// task is one subagent launch, kept on the parent session (served as
// /debug/sessions "tasks", keyed by launching toolCallId).
type task struct {
	ToolCallID  string      `json:"toolCallId"`
	Version     int         `json:"version"`
	Agent       string      `json:"agent"`
	Type        string      `json:"type,omitempty"`
	Description string      `json:"description,omitempty"`
	Prompt      string      `json:"prompt,omitempty"`
	Model       string      `json:"model,omitempty"`
	Status      string      `json:"status"`
	Abandoned   bool        `json:"abandoned,omitempty"`
	StartedAt   time.Time   `json:"startedAt"`
	EndedAt     *time.Time  `json:"endedAt,omitempty"`
	DurationMs  *int64      `json:"durationMs,omitempty"`
	ToolUses    *int64      `json:"toolUses,omitempty"`
	Result      string      `json:"result,omitempty"`
	ChildID     string      `json:"childId,omitempty"`
	Calls       []string    `json:"calls,omitempty"`
	Tokens      *tokenUsage `json:"tokens,omitempty"`

	finished bool // the finish line was logged
}
