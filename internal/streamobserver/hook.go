package streamobserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

const (
	eventSessionStart  = "SessionStart"
	eventSessionEnd    = "SessionEnd"
	eventTurnStart     = "TurnStart"
	eventTurnEnd       = "TurnEnd"
	eventSubagentStart = "SubagentStart"
	eventSubagentStop  = "SubagentStop"
	eventStopFailure   = "StopFailure"
)

// HandleHook consumes Claude's native stdin payload. With no explicit opt-in it
// is a no-op, even before reading stdin. The executable deliberately suppresses
// errors and emits no output: an observer must never become an agent decision.
func HandleHook(ctx context.Context, in io.Reader, endpoint string) error {
	if endpoint == "" {
		return nil
	}
	const maxInput = 4 << 20
	data, err := io.ReadAll(io.LimitReader(in, maxInput+1))
	if err != nil {
		return fmt.Errorf("read hook payload: %w", err)
	}
	if len(data) > maxInput {
		return errors.New("hook input exceeds 4 MiB")
	}
	var raw struct {
		SessionID       string `json:"session_id"`
		Transcript      string `json:"transcript_path"`
		Cwd             string `json:"cwd"`
		Name            string `json:"hook_event_name"`
		AgentID         string `json:"agent_id"`
		AgentType       string `json:"agent_type"`
		AgentTranscript string `json:"agent_transcript_path"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("decode Claude hook: %w", err)
	}
	e := Event{Repo: raw.Cwd, SessionID: raw.SessionID, Transcript: raw.Transcript}
	switch raw.Name {
	case eventSubagentStart, eventSubagentStop:
		e.Kind = raw.Name
	case eventSessionStart, eventSessionEnd:
		e.Kind = raw.Name
	case "UserPromptSubmit":
		e.Kind = eventTurnStart
	case "Stop", eventStopFailure:
		e.Kind = eventTurnEnd
		e.Failed = raw.Name == eventStopFailure
	default:
		return nil
	}
	if raw.AgentID != "" && raw.Name == eventStopFailure {
		e.Kind = eventSubagentStop
	}
	if e.Kind == eventSubagentStart || e.Kind == eventSubagentStop {
		if raw.AgentID == "" {
			return errors.New("subagent hook is missing agent_id")
		}
		e.AgentID, e.AgentType, e.AgentTranscript = raw.AgentID, raw.AgentType, raw.AgentTranscript
	} else if raw.AgentID != "" {
		// Common hook fields identify child-origin events. Never let one end
		// or reopen the parent session by treating it as a root lifecycle hook.
		return nil
	}
	if e.Repo == "" || e.SessionID == "" || e.Transcript == "" {
		return errors.New("incomplete Claude hook metadata")
	}
	return Forward(ctx, endpoint, e)
}
