package console

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/stream/claude"
)

const testCompleted = "completed"
const testModelCmd = "/model"

// Run the shipped plugin hooks against the real stdio bridge. Only the
// engine and HTTP endpoints are fakes. No Claude installation is needed.
func TestPluginRoundTrip(t *testing.T) { //nolint:paralleltest // changes process-wide redaction rules
	api, end := runPlugin(t, testAgentName, Controls{RemoteDecisions: true, AllowedSlashCommands: claude.ConsoleCommands()}, "testdata/plugin.mjs")
	seq := api.queuePrompt("show status")
	var requestID string
	api.waitFor(t, "plugin forwards permission", func() bool {
		for id, summary := range api.permissions {
			if strings.Contains(summary, acmeSecret) || !strings.HasPrefix(summary, "docs/") ||
				!api.shortened || len(summary) != maxSummaryBytes {
				t.Errorf("permission preview received by API: secret present=%t, shortened=%t, bytes=%d",
					strings.Contains(summary, acmeSecret), api.shortened, len(summary))
			}
			requestID = id
			return true
		}
		return false
	})
	checkQueuedWithdrawal(t, api)
	api.queueCommand(t, livestream.CommandStop, livestream.StopBody{PromptSeq: seq})
	api.queueCommand(t, livestream.CommandDecision, map[string]string{"request_id": requestID, "decision": decisionAllow})
	api.waitFor(t, "plugin reports permission and turn completion", func() bool {
		return api.resolved[requestID] == decisionAllow && len(api.events) >= 7
	})
	modelSeq := api.queuePrompt(testModelCmd)
	api.waitFor(t, "confirmed model reaches API", func() bool { return len(api.events) >= 9 })
	end()
	api.mu.Lock()
	defer api.mu.Unlock()
	want := []string{testTurnStart, testTurnEnd, livestream.EventPromptSent, testTurnStart, livestream.EventPromptRead, livestream.EventPromptCancelled, testTurnEnd, livestream.EventPromptSent, livestream.EventPromptRead}
	if len(api.events) != len(want) {
		t.Fatalf("unexpected events: %+v", api.events)
	}
	var read struct {
		Seq    int64             `json:"seq"`
		Result map[string]string `json:"command_result"`
	}
	if err := json.Unmarshal(api.events[8].Body, &read); err != nil || read.Seq != modelSeq || len(read.Result) != 2 || read.Result["kind"] != "model" || read.Result["model"] != "claude-sonnet-5-5" {
		t.Fatalf("unexpected model acknowledgement: %s", api.events[8].Body)
	}
	// The API accepts completed/interrupted/failed, not Claude's reason names.
	for index, reason := range map[int]string{1: testCompleted, 6: "interrupted"} {
		var body struct {
			Reason string `json:"reason"`
		}
		if err := json.Unmarshal(api.events[index].Body, &body); err != nil || body.Reason != reason {
			t.Errorf("turn outcome %d: %s, want %s", index, api.events[index].Body, reason)
		}
	}
	for i, kind := range want {
		if api.events[i].Kind != kind {
			t.Errorf("event %d = %s, want %s", i, api.events[i].Kind, kind)
		}
	}
}

// While the first turn is still active, the next poll acknowledges Stop
// by cursor. The separate cancellation event settles the held prompt.
func checkQueuedWithdrawal(t *testing.T, api *fakeConsoleAPI) {
	t.Helper()
	queued := api.queuePrompt("withdraw before submission")
	api.queueCommand(t, livestream.CommandStop, livestream.StopBody{PromptSeq: queued})
	api.waitFor(t, "Stop acknowledged and queued prompt withdrawn", func() bool {
		if api.acknowledged < api.nextSeq {
			return false
		}
		for _, event := range api.events {
			var body struct {
				Seq int64  `json:"seq"`
				Why string `json:"why"`
			}
			if event.Kind == livestream.EventPromptCancelled && json.Unmarshal(event.Body, &body) == nil && body.Seq == queued && body.Why == livestream.PromptStopped {
				return true
			}
		}
		return false
	})
}

func runPlugin(t *testing.T, agent string, controls Controls, args ...string) (*fakeConsoleAPI, func()) {
	t.Helper()
	configureTestRedaction(t)
	// The test context is cancelled before cleanup. Let the child exit on End
	// before the cleanup below cancels the bounded process context.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 20*time.Second)
	t.Cleanup(cancel)
	const flag = "--experimental-strip-types"
	if err := exec.CommandContext(ctx, "node", flag, "-e", "").Run(); err != nil {
		t.Skip("requires Node with TypeScript stripping")
	}
	api, srv := newFakeConsoleAPI(t)
	client := livestream.NewClient(livestream.Config{Credentials: staticCreds{apiURL: srv.URL, repoID: testGroupULID, token: testToken}, StateDir: t.TempDir()})
	t.Cleanup(client.Close)
	plugin := exec.CommandContext(ctx, "node", append([]string{flag}, args...)...)
	plugin.Stderr = os.Stderr
	in, err := plugin.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := plugin.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = plugin.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if t.Failed() {
			cancel()
		}
		if err := plugin.Wait(); err != nil {
			t.Errorf("plugin: %v", err)
		}
	})
	done := make(chan error, 1)
	go func() {
		done <- RunStdio(ctx, StdioConfig{Client: client, SessionID: "session-plugin", AgentName: agent, Machine: testMachine, Controls: controls}, in, out)
		_ = out.Close()
	}()
	api.waitFor(t, "plugin enables control", func() bool { return api.lastControl != nil && api.lastControl.On })
	return api, func() {
		t.Helper()
		api.queueCommand(t, livestream.CommandEnd, struct{}{})
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
	}
}

func TestCommandResultMatchesSubmission(t *testing.T) {
	t.Parallel()
	const usageCmd = "/usage"
	for _, tc := range []struct{ cmd, raw, want string }{
		{testModelCmd, `{"kind":"model","model":"example-2.1:1","usd":4,"text":"private"}`, `{"model":"example-2.1:1","kind":"model"}`},
		{testModelCmd, `{"kind":"unavailable","model":"private"}`, `{"kind":"unavailable"}`},
		{testModelCmd, `{"kind":"model","model":"private output"}`, ""},
		{testModelCmd, `{"kind":"cost","usd":3}`, ""},
		{testModelCmd, `{"kind":"model_denied","model":"private"}`, ""},
		{"/model older-client", `{"kind":"model_denied","model":"private"}`, `{"kind":"model_denied"}`},
		{"", `{"kind":"model","model":"example"}`, ""},
		{testCostCmd, `{"kind":"estimated_cost","usd":0,"tokens":7}`, `{"kind":"estimated_cost","usd":0}`},
		{testSlashCmd, `{"kind":"compacted","before":8,"after":5,"model":"private"}`, `{"kind":"compacted","before":8,"after":5}`},
		{usageCmd, `{"kind":"usage","tokens":1,"raw":"secret"}`, `{"kind":"usage","tokens":1}`},
		{usageCmd, `{"kind":"usage","tokens":"bad"}`, ""},
		{usageCmd, `{"kind":"private output"}`, ""},
	} {
		msg := stdioInMsg{CommandResult: json.RawMessage(tc.raw)}
		cmd, ok := pageCommand(tc.cmd, claude.ConsoleCommands())
		if !ok {
			t.Fatalf("unexpected command refusal %q", tc.cmd)
		}
		if got := string(cleanResult(cmd, msg)); got != tc.want {
			t.Errorf("%s result = %q, want %q", tc.cmd, got, tc.want)
		}
		msg.TurnID = "turn"
		if cleanResult(cmd, msg) != nil {
			t.Fatal("accepted result on model turn")
		}
	}
}

func TestMalformedCommandResultKeepsReceipt(t *testing.T) {
	t.Parallel()
	var msg stdioInMsg
	if err := json.Unmarshal([]byte(`{"kind":"prompt.read","seq":8,"command_result":{"kind":"usage","tokens":"bad"}}`), &msg); err != nil || msg.Seq != 8 {
		t.Fatalf("lost receipt for invalid measurement: %v", err)
	}
}

func TestOpenCodeConsoleRoundTrip(t *testing.T) { //nolint:paralleltest // changes process-wide redaction rules
	api, end := runPlugin(t, "OpenCode", Controls{DisableStop: true}, "testdata/opencode.mjs")
	seq := api.queuePrompt("from web")
	api.waitFor(t, "OpenCode completion", func() bool {
		return len(api.events) >= 3
	})
	end()
	api.mu.Lock()
	defer api.mu.Unlock()
	want := []string{testTurnStart, livestream.EventPromptRead, testTurnEnd}
	if len(api.events) != len(want) {
		t.Fatalf("unexpected events: %+v", api.events)
	}
	var turn string
	for i, event := range api.events {
		var body struct {
			Seq    int64  `json:"seq"`
			Turn   string `json:"turn_id"`
			Reason string `json:"reason"`
		}
		if err := json.Unmarshal(event.Body, &body); err != nil || event.Kind != want[i] || body.Turn == "" || (i > 0 && turn != body.Turn) {
			t.Fatalf("unexpected OpenCode event %d: %+v", i, event)
		}
		turn = body.Turn
		if event.Kind == livestream.EventPromptRead && body.Seq != seq {
			t.Fatalf("read wrong prompt: %d", body.Seq)
		}
		if event.Kind == testTurnEnd && body.Reason != testCompleted {
			t.Fatalf("unexpected end: %s", body.Reason)
		}
	}
}
