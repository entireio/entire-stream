package sessionsource

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"

	"github.com/entireio/cli/redact"
	"github.com/entireio/cli/transcript"
)

// Fake secrets the CLI's built-in rules find: an AWS access key ID and a
// database URL with a password. Split so that scanners of this source don't.
var (
	fakeAWSKey   = "AKIA" + "Q3XZ7MTW5RVKJ2PN"
	fakeDBSecret = "Tr0ub4dor" + "-x9q"
	fakeDBURL    = "postgres://stream:" + fakeDBSecret + "@db.internal:5432/app"
)

// secretTranscript is a transcript of one agent with the fake secrets in a
// prompt, a tool call's input and its result.
type secretTranscript struct {
	name    string
	data    []byte
	adapter func() Adapter
	opts    transcript.Options
}

func secretTranscripts() []secretTranscript {
	lines := func(l ...string) []byte { return []byte(strings.Join(l, "\n") + "\n") }
	return []secretTranscript{{
		name: "claude",
		data: lines(
			`{"parentUuid":null,"isSidechain":false,"type":"user","message":{"role":"user","content":"deploy with `+fakeAWSKey+` please"},"uuid":"00000000-0000-4000-8000-000000000001","timestamp":"2026-03-18T00:03:14.992Z","cwd":"/repo","sessionId":"s1"}`,
			`{"parentUuid":"00000000-0000-4000-8000-000000000001","isSidechain":false,"type":"assistant","message":{"model":"claude-opus-5-5","id":"msg_01","type":"message","role":"assistant","content":[{"type":"tool_use","id":"toolu_01","name":"Bash","input":{"command":"psql `+fakeDBURL+`"}}]},"uuid":"00000000-0000-4000-8000-000000000002","timestamp":"2026-03-18T00:03:15.992Z","cwd":"/repo","sessionId":"s1"}`,
			`{"parentUuid":"00000000-0000-4000-8000-000000000002","isSidechain":false,"type":"user","message":{"role":"user","content":[{"tool_use_id":"toolu_01","type":"tool_result","content":"connected to `+fakeDBURL+` as `+fakeAWSKey+`"}]},"uuid":"00000000-0000-4000-8000-000000000003","timestamp":"2026-03-18T00:03:16.992Z","cwd":"/repo","sessionId":"s1"}`,
			`{"parentUuid":"00000000-0000-4000-8000-000000000003","isSidechain":false,"type":"assistant","message":{"model":"claude-opus-5-5","id":"msg_02","type":"message","role":"assistant","content":[{"type":"text","text":"Connected."}]},"uuid":"00000000-0000-4000-8000-000000000004","timestamp":"2026-03-18T00:03:17.992Z","cwd":"/repo","sessionId":"s1"}`,
		),
		adapter: func() Adapter { return transcript.NewClaudeAdapter() },
		opts:    foldOpts,
	}, {
		name: "pi",
		data: lines(
			`{"type":"session","version":3,"id":"s1","timestamp":"2026-01-01T00:00:00Z","cwd":"/w"}`,
			`{"type":"message","id":"u1","parentId":null,"timestamp":"2026-01-01T00:00:01Z","message":{"role":"user","content":[{"type":"text","text":"deploy with `+fakeAWSKey+` please"}]}}`,
			`{"type":"message","id":"a1","parentId":"u1","timestamp":"2026-01-01T00:00:02Z","message":{"role":"assistant","content":[{"type":"text","text":"connecting"},{"type":"toolCall","id":"c1","name":"bash","arguments":{"command":"psql `+fakeDBURL+`"}}]}}`,
			`{"type":"message","id":"t1","parentId":"a1","timestamp":"2026-01-01T00:00:03Z","message":{"role":"toolResult","toolCallId":"c1","toolName":"bash","content":[{"type":"text","text":"connected to `+fakeDBURL+` as `+fakeAWSKey+`"}],"isError":false}}`,
		),
		adapter: func() Adapter { return transcript.NewPiAdapter() },
		opts:    transcript.Options{Agent: "pi", CLIVersion: "0.5.1"},
	}}
}

func redactWhole(t *testing.T, data []byte) []byte {
	t.Helper()
	r, err := redact.JSONLBytes(data)
	if err != nil {
		t.Fatal(err)
	}
	return r.Bytes()
}

// Redacting a transcript line by line, as the source does, gives what
// redacting the whole file gives, as checkpoints do: a single line takes the
// library's single-JSON-value path, a file its line path.
func TestLineByLineRedactionEqualsWholeFile(t *testing.T) {
	t.Parallel()
	inputs := map[string][]byte{}
	for _, path := range allFixtures {
		inputs[filepath.Base(path)] = readFixture(t, path)
	}
	for _, st := range secretTranscripts() {
		inputs[st.name+" with secrets"] = st.data
	}
	for name, data := range inputs {
		var lines []byte
		for line := range bytes.Lines(data) {
			lines = append(lines, redactWhole(t, line)...)
		}
		if !bytes.Equal(lines, redactWhole(t, data)) {
			t.Errorf("%s: line-by-line redaction differs from the whole file's", name)
		}
	}
}

// The secrets in a transcript never reach an event, from a straight read or
// a reread (ResetTo), and the records fold to transcript.Convert of the
// transcript redacted whole: what a checkpoint of it stores.
func TestStreamedSecretsAreRedacted(t *testing.T) {
	t.Parallel()
	for _, st := range secretTranscripts() {
		t.Run(st.name, func(t *testing.T) {
			t.Parallel()
			tr := fileTranscript(writeTemp(t, st.data))
			tr.NewAdapter = st.adapter
			s := newUncachedSource(t, tr)
			events := drain(t, s)
			if err := s.ResetTo(3); err != nil {
				t.Fatal(err)
			}
			requireSameEvents(t, drain(t, s), events[2:])

			placeholders := 0
			f := transcript.NewFolder(st.opts)
			for _, e := range events {
				for _, secret := range []string{fakeAWSKey, fakeDBSecret} {
					if bytes.Contains(e.Body, []byte(secret)) {
						t.Errorf("%s event carries the secret %q", e.Kind, secret)
					}
				}
				placeholders += bytes.Count(e.Body, []byte(redact.RedactedPlaceholder))
				if e.Kind == kindRecords {
					if _, err := f.Apply(decodeRecords(t, e)); err != nil {
						t.Fatal(err)
					}
				}
			}
			if placeholders < 4 {
				t.Errorf("events carry %d placeholders, want one per secret (4)", placeholders)
			}
			want, err := transcript.Convert(redactWhole(t, st.data), st.opts)
			if err != nil {
				t.Fatal(err)
			}
			if got := f.Lines(); !bytes.Equal(got, want) {
				t.Fatalf("folded records differ from Convert of the redacted transcript:\ngot  %s\nwant %s", got, want)
			}
		})
	}
}

// When the redaction scanner fails, the source produces nothing from the
// line: Next and ResetTo return the error instead of an unredacted event.
func TestRedactionFailureProducesNothing(t *testing.T) {
	redact.WithScannerDegradedSole(t) // process-wide: not parallel
	st := secretTranscripts()[0]
	tr := fileTranscript(writeTemp(t, st.data))
	s := newUncachedSource(t, tr)
	if e, ok, err := s.Next(); err != nil || !ok || e.Kind != kindOpen {
		t.Fatalf("first Next = %s, %v, %v; want session.open", e.Kind, ok, err)
	}
	if e, ok, err := s.Next(); err == nil || ok {
		t.Fatalf("Next on a line the scanner failed = %s %s, %v; want an error", e.Kind, e.Body, ok)
	} else if !strings.Contains(err.Error(), "redaction failed") {
		t.Fatalf("error %q does not say redaction failed", err)
	}
	if err := s.ResetTo(3); err == nil {
		t.Fatal("ResetTo over a line the scanner failed: no error")
	}
}

// A window over a history whose reading fails is no window: Window
// positions the source at seq 1 without an error, and the stream's own
// read meets the error, as it would without windows (the stream stops on
// it, rather than failing to start).
func TestRedactionFailureLeavesNoWindow(t *testing.T) {
	redact.WithScannerDegradedSole(t) // process-wide: not parallel
	st := secretTranscripts()[0]
	s := newUncachedSource(t, fileTranscript(writeTemp(t, st.data)))
	if start, err := s.Window(1); err != nil || start != 0 {
		t.Fatalf("Window = %d, %v; want no window and no error", start, err)
	}
	if e, ok, err := s.Next(); err != nil || !ok || e.Kind != kindOpen {
		t.Fatalf("first Next = %s, %v, %v; want session.open", e.Kind, ok, err)
	}
	if _, _, err := s.Next(); err == nil || !strings.Contains(err.Error(), "redaction failed") {
		t.Fatalf("Next on a line the scanner failed: %v, want the redaction error", err)
	}
}

// A source remembers at most cleanMax clean lines, so its memory is bounded
// however long the transcript; a reread still gives the same events.
func TestCleanLinesAreBounded(t *testing.T) {
	t.Parallel()
	s := newUncachedSource(t, fileTranscript(fixtures[0]))
	s.cleanMax = 2
	s.Ended()
	straight := drain(t, s)
	if len(s.clean) != 2 {
		t.Fatalf("remembered %d clean lines, want 2", len(s.clean))
	}
	if err := s.ResetTo(1); err != nil {
		t.Fatal(err)
	}
	requireSameEvents(t, drain(t, s), straight)
	if len(s.clean) != 2 {
		t.Fatalf("remembered %d clean lines after a reread, want 2", len(s.clean))
	}
}
