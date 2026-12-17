package claude

import (
	"encoding/json"
	"regexp"
)

// ConsoleCommands lists the native commands offered by the Claude plugin.
func ConsoleCommands() []string {
	return []string{"/compact", "/cost", "/model", "/usage"}
}

// Only structured measurements and outcome codes cross the bridge.
type commandResult struct {
	Model      string   `json:"model,omitempty"`
	Kind       string   `json:"kind"`
	USD        *float64 `json:"usd,omitempty"`
	Tokens     *int64   `json:"tokens,omitempty"`
	Window     *int64   `json:"window,omitempty"`
	FiveHour   *float64 `json:"five_hour,omitempty"`
	SevenDay   *float64 `json:"seven_day,omitempty"`
	SpendLimit *float64 `json:"spend_limit,omitempty"`
	Before     *int64   `json:"before,omitempty"`
	After      *int64   `json:"after,omitempty"`
}

var modelID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)

// ConsoleResult validates a plugin response. A plugin may report a measurement or a known outcome, never arbitrary
// output text. Keep the acknowledgement even if the optional result is bad.
func ConsoleResult(raw json.RawMessage) json.RawMessage {
	var r commandResult
	if json.Unmarshal(raw, &r) != nil {
		return nil
	}
	switch r.Kind {
	case "model":
		if !modelID.MatchString(r.Model) {
			return nil
		}
	case "cost", "estimated_cost", "usage", "compacted", "too_short", "skipped", "failed", "unavailable", "model_denied", "model_unconfirmed":
		r.Model = ""
	default:
		return nil
	}
	clean, err := json.Marshal(r)
	if err != nil {
		return nil
	}
	return clean
}
