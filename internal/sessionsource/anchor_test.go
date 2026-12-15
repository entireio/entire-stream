package sessionsource

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/entireio/cli/transcript"
)

// anchoredTranscript is one agent's transcript with a turn anchor stored the
// way that agent stores the context Entire injects for a turn.
type anchoredTranscript struct {
	name    string
	data    []byte
	adapter func() Adapter
	opts    transcript.Options
	want    transcript.TurnAnchor
}

// Real-shaped values: agent session IDs are UUIDs and turn IDs are the CLI's
// 12 hex digits, so the redaction scanner sees what it sees in a session.
const (
	anchorTurn    = "3f9c1a7b2e4d"
	anchorPointer = "Entire is enabled for this repo."
)

func anchoredTranscripts(t *testing.T) []anchoredTranscript {
	t.Helper()
	lines := func(l ...string) []byte { return []byte(strings.Join(l, "\n") + "\n") }
	quote := func(s string) string {
		b, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	anchor := func(agent, session string) string {
		text, err := transcript.FormatTurnAnchor(agent, session, anchorTurn)
		if err != nil {
			t.Fatal(err)
		}
		return text + "\n\n" + anchorPointer
	}

	const claudeSession = "8b89dece-0f9b-4965-8436-fcec80f5ea06"
	const piSession = "0199fake-0000-7000-8000-000000000001"
	const codexSession = "019a2b3c-4d5e-7f60-8a9b-0c1d2e3f4a5b"
	return []anchoredTranscript{{
		name: "claude",
		data: lines(
			`{"parentUuid":null,"isSidechain":false,"type":"user","message":{"role":"user","content":"rename the flag"},"uuid":"00000000-0000-4000-8000-000000000001","timestamp":"2026-12-04T09:00:00.000Z","cwd":"/repo","sessionId":"`+claudeSession+`"}`,
			`{"parentUuid":"00000000-0000-4000-8000-000000000001","isSidechain":false,"type":"attachment","attachment":{"type":"hook_additional_context","content":[`+quote(anchor("claude-code", claudeSession))+`],"hookName":"UserPromptSubmit","toolUseID":"hook-1","hookEvent":"UserPromptSubmit"},"uuid":"00000000-0000-4000-8000-000000000002","timestamp":"2026-12-04T09:00:00.100Z","cwd":"/repo","sessionId":"`+claudeSession+`"}`,
			`{"parentUuid":"00000000-0000-4000-8000-000000000002","isSidechain":false,"type":"assistant","message":{"model":"claude-opus-5-5","id":"msg_01","type":"message","role":"assistant","content":[{"type":"text","text":"Renamed."}]},"uuid":"00000000-0000-4000-8000-000000000003","timestamp":"2026-12-04T09:00:01.000Z","cwd":"/repo","sessionId":"`+claudeSession+`"}`,
		),
		adapter: func() Adapter { return transcript.NewClaudeAdapter() },
		opts:    foldOpts,
		want:    transcript.TurnAnchor{Session: "claude-code:" + claudeSession, Turn: anchorTurn},
	}, {
		name: "pi",
		data: lines(
			`{"type":"session","version":3,"id":"`+piSession+`","timestamp":"2026-12-04T09:00:00Z","cwd":"/repo"}`,
			`{"type":"message","id":"u1","parentId":null,"timestamp":"2026-12-04T09:00:01Z","message":{"role":"user","content":[{"type":"text","text":"rename the flag"}]}}`,
			`{"type":"custom_message","id":"x1","parentId":"u1","timestamp":"2026-12-04T09:00:01Z","customType":"entire-context","display":false,"content":`+quote(anchor("pi", piSession))+`}`,
			`{"type":"message","id":"a1","parentId":"x1","timestamp":"2026-12-04T09:00:02Z","message":{"role":"assistant","content":[{"type":"text","text":"Renamed."}]}}`,
		),
		adapter: func() Adapter { return transcript.NewPiAdapter() },
		opts:    transcript.Options{Agent: "pi", CLIVersion: foldOpts.CLIVersion},
		want:    transcript.TurnAnchor{Session: "pi:" + piSession, Turn: anchorTurn},
	}, {
		name: "codex",
		// An item-path rollout, the only kind the stream follows; the anchor
		// is a developer message's response_item, after the turn's user item.
		data: lines(
			`{"timestamp":"2026-12-04T09:00:00.000Z","type":"session_meta","payload":{"id":"`+codexSession+`"}}`,
			`{"timestamp":"2026-12-04T09:00:01.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t1"}}`,
			`{"timestamp":"2026-12-04T09:00:01.000Z","type":"turn_context","payload":{"turn_id":"t1","cwd":"/repo","model":"gpt-5"}}`,
			`{"timestamp":"2026-12-04T09:00:02.000Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"rename the flag"}]}}`,
			`{"timestamp":"2026-12-04T09:00:02.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t1","item":{"type":"UserMessage","id":"u1","content":[{"type":"text","text":"rename the flag"}]}}}`,
			fmt.Sprintf(`{"timestamp":"2026-12-04T09:00:02.100Z","type":"response_item","payload":{"type":"message","role":"developer","id":"dev1","content":[{"type":"input_text","text":%s}]}}`, quote(anchor("codex", codexSession))),
			`{"timestamp":"2026-12-04T09:00:03.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t1","item":{"type":"AgentMessage","id":"m1","content":[{"type":"Text","text":"Renamed."}]}}}`,
			`{"timestamp":"2026-12-04T09:00:04.000Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"t1"}}`,
		),
		adapter: func() Adapter { return transcript.NewCodexRolloutAdapter() },
		opts:    transcript.Options{Agent: "codex", CLIVersion: foldOpts.CLIVersion},
		want:    transcript.TurnAnchor{Session: "codex:" + codexSession, Turn: anchorTurn},
	}}
}

// A turn anchor the CLI injected reaches entire-api as one anchor record,
// unchanged by the stream's line-by-line redaction, from a straight read and
// a reread (ResetTo), and the records fold to Convert of the transcript
// redacted whole: what a checkpoint of it stores.
func TestTurnAnchorsAreStreamed(t *testing.T) {
	t.Parallel()
	for _, at := range anchoredTranscripts(t) {
		t.Run(at.name, func(t *testing.T) {
			t.Parallel()
			tr := fileTranscript(writeTemp(t, at.data))
			tr.NewAdapter = at.adapter
			s := newUncachedSource(t, tr)
			events := drain(t, s)
			if err := s.ResetTo(2); err != nil {
				t.Fatal(err)
			}
			requireSameEvents(t, drain(t, s), events[1:])

			var anchors []transcript.TurnAnchor
			f := transcript.NewFolder(at.opts)
			for _, e := range recordsEvents(events) {
				records := decodeRecords(t, e)
				for _, r := range records {
					if r.Op == transcript.OpAnchor && r.Anchor != nil {
						anchors = append(anchors, *r.Anchor)
					}
				}
				if _, err := f.Apply(records); err != nil {
					t.Fatal(err)
				}
			}
			if len(anchors) != 1 || anchors[0] != at.want {
				t.Fatalf("anchor records %+v, want one %+v", anchors, at.want)
			}
			want, err := transcript.Convert(redactWhole(t, at.data), at.opts)
			if err != nil {
				t.Fatal(err)
			}
			if got := f.Lines(); !bytes.Equal(got, want) {
				t.Fatalf("folded records differ from Convert of the redacted transcript:\ngot  %s\nwant %s", got, want)
			}
			if !bytes.Contains(want, []byte(`"type":"anchor"`)) {
				t.Fatalf("Convert kept no anchor line:\n%s", want)
			}
		})
	}
}
