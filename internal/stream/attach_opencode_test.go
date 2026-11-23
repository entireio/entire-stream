package stream

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/stream/opencode"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// attach opencode:<id> streams the checkout's OpenCode session, exported
// with a fake opencode, until Ctrl-C, which leaves the stream open; list
// then shows it from its session log, stopped and all sent. A revert made
// while nothing streamed is a drop on the next attach, which sends nothing
// twice: what was sent folds to Convert of the session's last export.
// Another checkout's session is refused.
func TestAttachAndListOpenCode(t *testing.T) {
	for _, version := range []string{streamtest.OpenCode1Version, streamtest.OpenCode2Version} {
		t.Run(version, func(t *testing.T) {
			e := newAttachEnv(t)
			o := streamtest.NewFakeOpenCode(t, version, "")
			t.Setenv("PATH", filepath.Dir(o.Bin)+string(os.PathListSeparator)+os.Getenv("PATH"))
			id := streamtest.OpenCode1ID // the fixtures' v1 exports: OpenCode 2 reads them too
			o.List(t, id+"@"+filepath.Join(e.repo, "sub")+"@1700000000000", "ses_elsewhere@/elsewhere@1700000000001")
			o.ExportAs(t, id, "v1_3.json")

			stop := e.attach(t, opencode.Name+":"+id)
			streamtest.WaitFor(t, "the session's messages", func() bool {
				return streamtest.Count(e.in.Stored(id), streamtest.KindRecords) == 5
			})
			e.waitAcked(t, id, len(e.in.Stored(id)))
			if stderr, err := stop(); err != nil {
				t.Fatalf("attach: %v\n%s", err, stderr)
			}
			var out, errout bytes.Buffer
			if err := Run(t.Context(), []string{listCmd}, strings.NewReader(""), &out, &errout); err != nil {
				t.Fatalf("list: %v\n%s", err, errout.String())
			}
			if rows := listRows(t, out.String()); len(rows) != 1 || listCells(rows[0])[0] != opencode.Name+":"+id || listCells(rows[0])[3] != streamerStopped || listCells(rows[0])[5] != transcriptAllSent {
				t.Fatalf("list printed\n%s\nwant only opencode:%s, stopped, all sent\n%s", out.String(), id, errout.String())
			}

			o.ExportAs(t, id, "v1_4.json") // reverted while nothing streamed
			stop = e.attach(t, opencode.Name+":"+id)
			streamtest.WaitFor(t, "the drops", func() bool { return streamtest.Count(e.in.Stored(id), streamtest.KindRecords) == 7 }) // one per message
			if stderr, err := stop(); err != nil {
				t.Fatalf("attach: %v\n%s", err, stderr)
			}
			if got := e.in.Stored(id); len(e.in.StreamIDs(id)) != 1 || slices.Contains(got, streamtest.KindClose) {
				t.Fatalf("stored %v on %d streams, want one, left open", got, len(e.in.StreamIDs(id)))
			}
			if got, want := foldStored(t, e.in, id), convertFixture(t, "v1_4.json"); !bytes.Equal(got, want) {
				t.Fatalf("streamed records fold to\n%s\nwant\n%s", got, want)
			}
			if err := Run(t.Context(), []string{attachCmd, opencode.Name + ":ses_elsewhere"}, strings.NewReader(""), io.Discard, io.Discard); err == nil || !strings.Contains(err.Error(), "not in this checkout") {
				t.Errorf("attach of another checkout's session: %v", err)
			}
		})
	}
}

// foldStored folds every record the ingest stored of session id, as an
// OpenCode transcript.
func foldStored(t *testing.T, in *streamtest.Ingest, id string) []byte {
	t.Helper()
	var records []transcript.Record
	kinds := in.Stored(id)
	for i, body := range in.Events(id) {
		if kinds[i] != streamtest.KindRecords {
			continue
		}
		var b struct {
			Records []transcript.Record `json:"records"`
		}
		if err := json.Unmarshal(body, &b); err != nil {
			t.Fatal(err)
		}
		records = append(records, b.Records...)
	}
	got, err := transcript.Fold(records, transcript.Options{Agent: opencode.Name})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func convertFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(streamtest.OpenCodeFixture(t, name))
	if err != nil {
		t.Fatal(err)
	}
	want, err := transcript.Convert(data, transcript.Options{Agent: opencode.Name})
	if err != nil {
		t.Fatal(err)
	}
	return want
}
