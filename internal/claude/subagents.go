package claude

import (
	"encoding/json"
	"strings"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// maxTaskRunes caps a subagent's task taken from its prompt or description.
const maxTaskRunes = 200

// subagentNaming names the subagents root session parent launches: the
// child streams it starts (childSessionID), and Claude's Agent tool input.
func subagentNaming(parent string) *sessionsource.SubagentNaming {
	return &sessionsource.SubagentNaming{
		ChildSessionID: func(agentID string) string {
			if validSessionID(agentID) != nil {
				return "" // never a child stream of ours
			}
			return childSessionID(parent, agentID)
		},
		Describe: describeToolCall,
	}
}

// describeToolCall names a Claude tool call by the subagent type it asks for
// (else the tool's name) and describes its task by its description (else the
// first line of its prompt).
func describeToolCall(toolName string, input json.RawMessage) (name, task string) {
	var in struct {
		SubagentType string `json:"subagent_type"`
		Description  string `json:"description"`
		Prompt       string `json:"prompt"`
	}
	_ = json.Unmarshal(input, &in) //nolint:errcheck // a field of another type stays empty
	name = strings.TrimSpace(in.SubagentType)
	if name == "" {
		name = toolName
	}
	task = strings.TrimSpace(in.Description)
	if task == "" {
		task, _, _ = strings.Cut(strings.TrimSpace(in.Prompt), "\n")
		task = strings.TrimSpace(task)
	}
	return name, shorten(task, maxTaskRunes)
}

// shorten cuts s to n runes, marking the cut with an ellipsis.
func shorten(s string, n int) string {
	runes := []rune(s)
	if len(runes) <= n {
		return s
	}
	return string(runes[:n-1]) + "…"
}
