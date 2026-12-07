package claude

import (
	"bytes"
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
