package console

import (
	"encoding/json"
	"testing"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/stream/pi"
)

func TestPiConsoleRoundTrip(t *testing.T) { //nolint:paralleltest // changes process-wide redaction rules
	api, end := runPlugin(t, "Pi", Controls{AllowedSlashCommands: pi.ConsoleCommands(), NoCommandArgs: true}, "../../agentguide/testdata/pi-console.mjs", "--bridge")
	type receipt struct {
		Seq    int64         `json:"seq"`
		Turn   string        `json:"turn_id"`
		Reason string        `json:"reason"`
		Result commandResult `json:"command_result"`
	}
	waitFor := func(kind string, match func(receipt) bool) {
		t.Helper()
		api.waitFor(t, kind, func() bool {
			for _, event := range api.events {
				var body receipt
				if event.Kind == kind && json.Unmarshal(event.Body, &body) == nil && match(body) {
					return true
				}
			}
			return false
		})
	}
	seq := api.queuePrompt("from web")
	waitFor(livestream.EventPromptRead, func(r receipt) bool { return r.Seq == seq && r.Turn != "" })
	modelSeq := api.queuePrompt(testModelCmd)
	waitFor(livestream.EventPromptRead, func(r receipt) bool {
		return r.Seq == modelSeq && r.Turn == "" && r.Result.Kind == "model" && r.Result.Model == "one"
	})
	checkQueuedWithdrawal(t, api)
	api.queueCommand(t, livestream.CommandStop, livestream.StopBody{PromptSeq: seq})
	waitFor(testTurnEnd, func(r receipt) bool { return r.Reason == "interrupted" })
	end()
}

func TestPiRefusesModelChangesBeforeDispatch(t *testing.T) {
	t.Parallel()
	b := stdioBridge{
		cfg:      StdioConfig{Controls: Controls{AllowedSlashCommands: pi.ConsoleCommands(), NoCommandArgs: true}},
		permMode: testDefaultMode, pendingPrompts: make(map[int64]submission),
	}
	for _, text := range []string{"/model other", " /MODEL  other", "/model\tother", "/model\nother"} {
		frame, why := b.reservePrompt(livestream.HostPrompt{Seq: 1, Text: text})
		if why != livestream.PromptRefused || frame.Kind != "" || len(b.pendingPrompts) != 0 {
			t.Fatalf("model change reached dispatch: %q", text)
		}
	}
}
