package cursor

import (
	"bytes"
	"os"
	"testing"

	"github.com/entireio/cli/transcript"
)

// What the live stream sends for a Cursor transcript (the records of the
// adapter Follow hands to sessionsource, fed as reads split the file) folds
// to what a checkpoint stores for it (transcript.Convert as the CLI's Cursor
// agent converts it).
func TestLiveRecordsFoldToTheStoredTranscript(t *testing.T) {
	t.Parallel()
	input, err := os.ReadFile("testdata/two_turns.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	opts := transcript.Options{Agent: "cursor"}
	want, err := transcript.Convert(input, opts)
	if err != nil {
		t.Fatal(err)
	}
	if len(bytes.Split(bytes.TrimSpace(want), []byte("\n"))) != 4 {
		t.Fatalf("the fixture converts to:\n%s\nwant its 4 messages (Cursor's id-less assistant lines of a turn merge)", want)
	}
	for _, chunk := range []int{1, 7, 64, len(input)} {
		a := transcript.NewCursorAdapter()
		var records []transcript.Record
		for rest := input; len(rest) > 0; {
			n := min(chunk, len(rest))
			records = append(records, a.Feed(rest[:n])...)
			rest = rest[n:]
		}
		records = append(records, a.Flush()...)
		got, err := transcript.Fold(records, opts)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("chunks of %d: the fold differs from Convert\ngot:\n%s\nwant:\n%s", chunk, got, want)
		}
	}
}
