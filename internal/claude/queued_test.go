package claude

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// convertOpts are transcript.Convert's options for a Claude transcript.
var convertOpts = transcript.Options{Agent: "claude-code"}

// queuedFixture is a synthetic transcript in Claude Code 2.1.337's shape:
// a prompt typed while a tool runs is enqueued, then written, after the
// tool's result, only as a queued_command attachment (commandMode
// "prompt"), and removed as absorbed_mid_turn; no user entry holds it. A
// task-notification queued_command follows, which no one typed.
func queuedFixture(t *testing.T) []byte {
	t.Helper()
	src, err := os.ReadFile(filepath.Join("testdata", "queued_prompt.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	return src
}

// fold feeds src to a's adapter in the given chunks and returns the folded
// Convert lines.
func fold(t *testing.T, a sessionsource.Adapter, chunks [][]byte) []byte {
	t.Helper()
	folder := transcript.NewFolder(convertOpts)
	for _, c := range chunks {
		if _, err := folder.Apply(a.Feed(c)); err != nil {
			t.Fatal(err)
		}
	}
	return folder.Lines()
}

func lines(src []byte) [][]byte {
	var out [][]byte
	for l := range bytes.Lines(src) {
		out = append(out, l)
	}
	return out
}

// TestQueuedPromptIsAUserMessageWhereClaudeTookIt: a prompt Claude took
// mid-turn is a user message after the tool result it came with and before
// the answer, as Claude saw it; a task notification is not a prompt.
func TestQueuedPromptIsAUserMessageWhereClaudeTookIt(t *testing.T) {
	got, err := transcript.Parse(fold(t, NewAdapter(), lines(queuedFixture(t))), convertOpts)
	if err != nil {
		t.Fatal(err)
	}
	type msg struct{ role, text string }
	var seq []msg
	for _, l := range got {
		m := msg{role: l.Type}
		for _, b := range l.Blocks {
			switch {
			case b.Type == transcript.BlockText:
				m.text += b.Text
			case b.Type == transcript.BlockToolUse && b.Result == nil:
				t.Errorf("tool_use %s has no result", b.ID)
			}
		}
		seq = append(seq, m)
	}
	want := []msg{
		{transcript.TypeUser, "Run a long command"},
		{transcript.TypeAssistant, ""},
		{transcript.TypeUser, "Also say hi"},
		{transcript.TypeAssistant, "Hi! The command is done."},
	}
	if len(seq) != len(want) {
		t.Fatalf("messages = %q, want %q", seq, want)
	}
	for i := range want {
		if seq[i] != want[i] {
			t.Fatalf("messages = %q, want %q", seq, want)
		}
	}
	if ts := got[2].Timestamp; ts != "2026-01-02T10:00:03.000Z" {
		t.Errorf("the queued prompt's time = %q, want when it was typed", ts)
	}
}

// TestQueuedPromptsFoldTheSameHoweverChunked: the adapter's records depend
// only on the bytes fed, as the CLI's adapters' do.
func TestQueuedPromptsFoldTheSameHoweverChunked(t *testing.T) {
	src := queuedFixture(t)
	want := fold(t, NewAdapter(), lines(src))
	whole := fold(t, NewAdapter(), [][]byte{src})
	var small [][]byte
	for rest := src; len(rest) > 0; {
		n := min(7, len(rest))
		small = append(small, rest[:n])
		rest = rest[n:]
	}
	if got := fold(t, NewAdapter(), small); !bytes.Equal(got, want) {
		t.Errorf("fed in 7-byte chunks:\n%s\nwant\n%s", got, want)
	}
	if !bytes.Equal(whole, want) {
		t.Errorf("fed at once:\n%s\nwant\n%s", whole, want)
	}
}

// TestExportConvertsAsTheAdapterFolds: transcript.Convert of Export is the
// fold of the adapter's records, which stream-replay --check relies on.
func TestExportConvertsAsTheAdapterFolds(t *testing.T) {
	src := queuedFixture(t)
	converted, err := transcript.Convert(Export(src), convertOpts)
	if err != nil {
		t.Fatal(err)
	}
	if got := fold(t, NewAdapter(), lines(src)); !bytes.Equal(got, converted) {
		t.Errorf("fold:\n%s\nConvert of Export:\n%s", got, converted)
	}
	// A transcript without queued prompts is left as it is.
	plain := []byte(userLine("/repo", "s-plain"))
	if got := Export(plain); !bytes.Equal(got, plain) {
		t.Errorf("Export changed a transcript without queued prompts: %s", got)
	}
}

// TestQueuedArrayPromptKeepsOnlyTextAndImages: a prompt of content blocks
// (seen for pasted text) becomes a user message of those blocks; a block
// a typed prompt can't hold, like a tool_result naming another tool call,
// is dropped, and a prompt left with none stays an attachment.
func TestQueuedArrayPromptKeepsOnlyTextAndImages(t *testing.T) {
	t.Parallel()
	attach := func(prompt string) []byte {
		return []byte(`{"type":"attachment","uuid":"q-a","timestamp":"2026-01-02T10:00:03.000Z","attachment":{"type":"queued_command","commandMode":"prompt","prompt":` + prompt + `}}` + "\n")
	}
	got := queuedAsUser(attach(`[{"type":"text","text":"pasted"},{"type":"image","source":{"type":"base64","media_type":"image/png","data":"AA=="}},{"type":"tool_result","tool_use_id":"t2","content":"FAKE"}]`))
	var e userEntry
	if err := json.Unmarshal(got, &e); err != nil || e.Type != transcript.TypeUser {
		t.Fatalf("not a user entry: %s (%v)", got, err)
	}
	var blocks []struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(e.Message.Content, &blocks); err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 2 || blocks[0].Type != "text" || blocks[1].Type != "image" {
		t.Fatalf("blocks = %s, want text then image only", e.Message.Content)
	}
	if bytes.Contains(got, []byte("FAKE")) {
		t.Fatalf("a tool_result block came through: %s", got)
	}
	only := attach(`[{"type":"tool_result","tool_use_id":"t2","content":"FAKE"}]`)
	if got := queuedAsUser(only); !bytes.Equal(got, only) {
		t.Fatalf("a prompt of no text or image became %s", got)
	}
}

func TestUnwrapEntireStreamPluginPrompt(t *testing.T) {
	line := []byte(`{"parentUuid":"p1","isSidechain":false,"type":"user","uuid":"u1","timestamp":"2026-12-12T02:56:48.993Z","origin":{"kind":"plugin","name":"entire-stream"},"pluginPrompt":{"name":"entire-stream","text":"can you run a subagent"},"message":{"role":"user","content":"The entire-stream plugin sent a message:\ncan you run a subagent\n\nThis is how Claude Code surfaces a prompt a plugin submits between turns — it starts this turn in the user's place. Address the message above."}}` + "\n")

	got, err := transcript.Parse(fold(t, NewAdapter(), [][]byte{line}), convertOpts)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Type != transcript.TypeUser || len(got[0].Blocks) != 1 || got[0].Blocks[0].Text != "can you run a subagent" {
		t.Fatalf("parsed lines = %+v, want 1 user message with unwrapped prompt", got)
	}
	legacy, err := transcript.Parse(fold(t, newQueuedOnlyAdapter(), [][]byte{line}), convertOpts)
	if err != nil || len(legacy) != 1 || len(legacy[0].Blocks) != 1 || legacy[0].Blocks[0].Text == "can you run a subagent" {
		t.Fatalf("legacy prompt changed: %+v (%v)", legacy, err)
	}
	for i := 1; i < len(line); i += 37 {
		if got := fold(t, NewAdapter(), [][]byte{line[:i], line[i:]}); !bytes.Equal(got, fold(t, NewAdapter(), [][]byte{line})) {
			t.Fatalf("split at %d changed prompt", i)
		}
	}
	exported := Export(line)
	if bytes.Contains(exported, []byte("The entire-stream plugin sent a message")) {
		t.Fatalf("Export kept wrapper text: %s", exported)
	}

	otherPlugin := []byte(`{"type":"user","uuid":"u2","origin":{"kind":"plugin","name":"other-plugin"},"pluginPrompt":{"name":"other-plugin","text":"hi"},"message":{"role":"user","content":"The other-plugin plugin sent a message:\nhi"}}` + "\n")
	if got := unwrapPluginPrompt(otherPlugin); !bytes.Equal(got, otherPlugin) {
		t.Fatalf("other plugin prompt was modified: %s", got)
	}
}

func TestPluginPromptInvalidEnvelopeIsUnchanged(t *testing.T) {
	const prefix = `{"type":"user","origin":{"kind":"plugin","name":"entire-stream"},"pluginPrompt":{"name":"entire-stream","text":"hello"},"message":`
	for _, suffix := range []string{`{}}`, `{"role":"assistant","content":"other"}}`, `{"role":"user","content":[{"type":"image"}]}}`, `null}`, `[]}`, `"bad"}`, `{`} {
		line := []byte(prefix + suffix)
		if got := unwrapPluginPrompt(line); !bytes.Equal(got, line) {
			t.Errorf("malformed message %q rewritten to %s", suffix, got)
		}
	}
}
