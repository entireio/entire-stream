package droid

import (
	"bytes"
	"os"
	"strings"
	"testing"

	"github.com/entireio/cli/transcript"
)

// droidAgent is the Options.Agent the stored (checkpoint) form of a Droid
// transcript is converted with.
const droidAgent = "factoryai-droid"

// fold is what the live stream sends for data: the records of a Droid
// adapter fed data in chunks of size n (as the reader does, split
// anywhere), folded as the viewer does.
func fold(t *testing.T, data []byte, n int) []byte {
	t.Helper()
	a := transcript.NewDroidAdapter()
	var records []transcript.Record
	for len(data) > 0 {
		k := min(n, len(data))
		records = append(records, a.Feed(data[:k])...)
		data = data[k:]
	}
	out, err := transcript.Fold(records, transcript.Options{Agent: droidAgent})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// Droid rewrites its header line (a new title, lastCwd) in place: the
// records, and so the stream's events, are the same for any header, which
// is what lets the reader replay a rewritten file and carry on. The CLI
// doesn't promise this (its own tests cover live equals stored), so it is
// checked here.
func TestHeaderRewritesKeepTheRecords(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile("testdata/session.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	first, rest, _ := bytes.Cut(data, []byte("\n"))
	want := fold(t, data, len(data))
	for _, h := range []string{
		strings.Replace(string(first), `"sessionTitle":"Greeting file"`, `"isSessionTitleManuallySet":false,"sessionTitle":"A much longer title for the greeting file"`, 1),
		`{"type":"session_start","id":"0d1e2f30-4152-4637-8899-aabbccddeeff","version":2,"cwd":"/work/repo"}`,
	} {
		rewritten := append([]byte(h+"\n"), rest...)
		if got := fold(t, rewritten, 64); !bytes.Equal(got, want) {
			t.Errorf("header %s: records\n%s\nwant\n%s", h, got, want)
		}
	}
}
