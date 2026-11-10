package claude

// The heads-up hooks Claude gets for one run, on its command line
// (--settings): nothing is written to Claude's settings.

import (
	"encoding/json"
	"io"
)

const (
	// The hook events of the heads-up: Claude's next prompt, and its next
	// edit.
	UserPromptSubmit = "UserPromptSubmit"
	PostToolUse      = "PostToolUse"
)

// WriteHookContext writes the answer of a hook for event that adds text to
// the agent's context (hookSpecificOutput.additionalContext), as Claude
// reads it from the hook's stdout.
func WriteHookContext(w io.Writer, event, text string) error {
	var answer struct {
		Output struct {
			Event   string `json:"hookEventName"`
			Context string `json:"additionalContext"`
		} `json:"hookSpecificOutput"`
	}
	answer.Output.Event, answer.Output.Context = event, text
	return json.NewEncoder(w).Encode(answer) //nolint:wrapcheck // the caller only checks it was written
}
