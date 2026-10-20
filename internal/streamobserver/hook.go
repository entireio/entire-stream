package streamobserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

const (
	eventSessionStart = "SessionStart"
	eventSessionEnd   = "SessionEnd"
	eventTurnStart    = "TurnStart"
	eventTurnEnd      = "TurnEnd"
)

// HandleHook consumes Claude's native stdin payload. With no explicit opt-in it
// is a no-op, even before reading stdin. The executable deliberately suppresses
// errors: an observer must never become an agent decision. Its only output is
// a SessionStart's systemMessage with the entire.io live link, when the
// observer returned one (TEMPORARY, forward_status.go).
func HandleHook(ctx context.Context, in io.Reader, out io.Writer, endpoint string) error {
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
		SessionID  string `json:"session_id"`
		Transcript string `json:"transcript_path"`
		Cwd        string `json:"cwd"`
		Name       string `json:"hook_event_name"`
		Source     string `json:"source"` // SessionStart: startup, resume, clear or compact
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("decode Claude hook: %w", err)
	}
	e := Event{Repo: raw.Cwd, SessionID: raw.SessionID, Transcript: raw.Transcript}
	switch raw.Name {
	case eventSessionStart, eventSessionEnd:
		e.Kind = raw.Name
	case "UserPromptSubmit":
		e.Kind = eventTurnStart
	case "Stop", "StopFailure":
		e.Kind = eventTurnEnd
		e.Failed = raw.Name == "StopFailure"
	default:
		return nil
	}
	if e.Repo == "" || e.SessionID == "" || e.Transcript == "" {
		return errors.New("incomplete Claude hook metadata")
	}
	link, err := forward(ctx, endpoint, e)
	if err != nil || link == "" || e.Kind != eventSessionStart || raw.Source == "compact" {
		return err
	}
	return writeLiveMessage(out, link)
}
