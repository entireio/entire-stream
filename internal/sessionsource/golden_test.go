package sessionsource

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// updateGolden rewrites testdata/golden from the events the source gives
// now. The files committed were made by the build before windows
// (sessionsource/6, main at 71ae79d7), so the test pins that a
// stream never windowed gives the events it gave then, byte for byte: a
// saved stream of that build resumes on this one without a restart.
var updateGolden = flag.Bool("update-golden", false, "rewrite testdata/golden")

// goldenEvent is one event as the golden files hold it: its body as a
// string, its bytes exactly.
type goldenEvent struct {
	Kind string `json:"kind"`
	TS   string `json:"ts"`
	Pos  int64  `json:"pos"`
	Body string `json:"body"`
}

// goldenCases are the committed fixtures, each with the hooks its tests
// give it, and the transcripts with secrets of each adapter.
func goldenCases(t *testing.T) map[string]Transcript {
	t.Helper()
	cases := map[string]Transcript{
		"claude_full":      fileTranscript(fixtures[0]),
		"claude_full2":     fileTranscript(fixtures[1]),
		"claude_subagents": subagentTranscript(subagentFixture, testNaming(nil)),
	}
	if filepath.Separator != '\\' { // editsTranscript rewrites its paths there, which moves Pos
		cases["claude_edits"] = editsTranscript(t, editsFixture, claudeEdits("/work/repo", "/work/repo/sub"))
	}
	for _, st := range secretTranscripts() {
		tr := fileTranscript(writeTemp(t, st.data))
		tr.NewAdapter = st.adapter
		cases[st.name+"_secrets"] = tr
	}
	return cases
}

func encodeGolden(t *testing.T, events []livestream.Event) []byte {
	t.Helper()
	var b bytes.Buffer
	for _, e := range events {
		line, err := json.Marshal(goldenEvent{Kind: e.Kind, TS: e.TS.UTC().Format(time.RFC3339Nano), Pos: e.Pos, Body: string(e.Body)})
		if err != nil {
			t.Fatal(err)
		}
		b.Write(line)
		b.WriteByte('\n')
	}
	return b.Bytes()
}

// A session's stream that is never windowed gives, read straight and from
// every seq (ResetTo), the events the build before windows gave: kinds,
// times, positions and bodies, byte for byte.
func TestUnwindowedEventsMatchTheBuildBeforeWindows(t *testing.T) {
	t.Parallel()
	for name, tr := range goldenCases(t) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newTestSource(t, tr)
			s.Ended()
			events := drain(t, s)
			got := encodeGolden(t, events)
			path := filepath.Join("testdata", "golden", name+".jsonl")
			if *updateGolden {
				if err := os.WriteFile(path, got, 0o600); err != nil {
					t.Fatal(err)
				}
				return
			}
			want, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				gotLines, wantLines := bytes.Split(got, []byte("\n")), bytes.Split(want, []byte("\n"))
				for i := range min(len(gotLines), len(wantLines)) {
					if !bytes.Equal(gotLines[i], wantLines[i]) {
						t.Fatalf("event %d differs from the build before windows:\ngot  %.300s\nwant %.300s", i+1, gotLines[i], wantLines[i])
					}
				}
				t.Fatalf("%d events, the build before windows gave %d", len(gotLines)-1, len(wantLines)-1)
			}
			for seq := int64(2); seq <= int64(len(events)); seq++ {
				if err := s.ResetTo(seq); err != nil {
					t.Fatalf("ResetTo(%d): %v", seq, err)
				}
				e, ok, err := s.Next()
				if err != nil || !ok {
					t.Fatalf("Next after ResetTo(%d): %v, %v", seq, ok, err)
				}
				if w := events[seq-1]; e.Kind != w.Kind || !e.TS.Equal(w.TS) || e.Pos != w.Pos || !bytes.Equal(e.Body, w.Body) {
					t.Fatalf("seq %d after ResetTo differs from the straight read", seq)
				}
			}
		})
	}
}
