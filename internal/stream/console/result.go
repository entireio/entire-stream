package console

import (
	"encoding/json"
	"regexp"
)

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

// A turnless acknowledgement may only return fields for the command we
// forwarded. Dropping an invalid result preserves the delivery receipt.
func cleanResult(cmd submission, msg stdioInMsg) json.RawMessage {
	var r commandResult
	if cmd.command == "" || msg.TurnID != "" || len(msg.CommandResult) == 0 || json.Unmarshal(msg.CommandResult, &r) != nil {
		return nil
	}
	out := commandResult{Kind: r.Kind}
	switch cmd.command {
	case "/model":
		switch r.Kind {
		case "model":
			if !modelID.MatchString(r.Model) {
				return nil
			}
			out.Model = r.Model
		case "unavailable":
		case "model_denied", "model_unconfirmed":
			if !cmd.hasArgs {
				return nil
			}
		default:
			return nil
		}
	case "/cost":
		switch r.Kind {
		case "cost", "estimated_cost":
			out.USD = r.USD
		case "unavailable":
		default:
			return nil
		}
	case "/usage":
		if r.Kind != "usage" {
			return nil
		}
		out.Tokens, out.Window = r.Tokens, r.Window
		out.FiveHour, out.SevenDay, out.SpendLimit = r.FiveHour, r.SevenDay, r.SpendLimit
	case "/compact":
		switch r.Kind {
		case "compacted":
			out.Before, out.After = r.Before, r.After
		case "too_short", "skipped", "failed":
		default:
			return nil
		}
	default:
		return nil
	}
	clean, err := json.Marshal(out)
	if err != nil {
		return nil
	}
	return clean
}
