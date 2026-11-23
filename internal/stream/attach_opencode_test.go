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

// longExport is an OpenCode 1 export of session id, longer than a pipe's
// buffer (64 KiB): a user message of 100 KiB and the assistant's answer.
func longExport(id string) []byte {
	text := strings.Repeat("the quick brown fox jumps over the lazy dog ", 100<<10/44)
	return []byte(`{"info":{"id":"` + id + `","title":"t"},"messages":[
 {"info":{"id":"msg_u1","sessionID":"` + id + `","role":"user","time":{"created":1700000000000}},"parts":[{"id":"prt_u1","type":"text","text":"` + text + `"}]},
 {"info":{"id":"msg_a1","sessionID":"` + id + `","role":"assistant","time":{"created":1700000001000}},"parts":[{"id":"prt_a1","type":"text","text":"ok"}]}
]}`)
}

// An export longer than a pipe's buffer is read whole: opencode, to a
// pipe, may print its first 64 KiB only and exit 0 (the fake always does).
func TestAttachOpenCodeLongExport(t *testing.T) {
	e := newAttachEnv(t)
	o := streamtest.NewFakeOpenCode(t, streamtest.OpenCode1Version, "")
	t.Setenv("PATH", filepath.Dir(o.Bin)+string(os.PathListSeparator)+os.Getenv("PATH"))
	id := streamtest.OpenCode1ID
	o.List(t, id+"@"+e.repo+"@1700000000000")
	export := longExport(id)
	o.ExportData(t, id, export)
	stop := e.attach(t, opencode.Name+":"+id)
	streamtest.WaitFor(t, "the session's messages", func() bool {
		return streamtest.Count(e.in.Stored(id), streamtest.KindRecords) == 2
	})
	stderr, err := stop()
	if err != nil {
		t.Fatalf("attach: %v\n%s", err, stderr)
	}
	want, err := transcript.Convert(export, transcript.Options{Agent: opencode.Name})
	if err != nil {
		t.Fatal(err)
	}
	if got := foldStored(t, e.in, id); !bytes.Equal(got, want) {
		t.Fatalf("streamed records fold to %d bytes, want %d (Convert of the export)", len(got), len(want))
	}
	if log := streamtest.StatusLogs(t, e.repo); strings.Contains(log, "Cannot export") {
		t.Fatalf("status log:\n%s", log)
	}
}

// While the session's exports fail, list says so (its log, sent or not,
// lacks the session's last changes); once one doesn't, it no longer does.
func TestListSaysOpenCodeExportFailed(t *testing.T) {
	e := newAttachEnv(t)
	o := streamtest.NewFakeOpenCode(t, streamtest.OpenCode1Version, "")
	t.Setenv("PATH", filepath.Dir(o.Bin)+string(os.PathListSeparator)+os.Getenv("PATH"))
	id := streamtest.OpenCode1ID
	o.List(t, id+"@"+e.repo+"@1700000000000")
	o.ExportAs(t, id, "v1_3.json")
	transcriptOf := func() string {
		t.Helper()
		var out, errout bytes.Buffer
		if err := Run(t.Context(), []string{listCmd}, strings.NewReader(""), &out, &errout); err != nil {
			t.Fatalf("list: %v\n%s", err, errout.String())
		}
		rows := listRows(t, out.String())
		if len(rows) != 1 {
			t.Fatalf("list printed\n%s\nwant opencode:%s", out.String(), id)
		}
		return listCells(rows[0])[5]
	}

	stop := e.attach(t, opencode.Name+":"+id)
	streamtest.WaitFor(t, "the session's messages", func() bool {
		return streamtest.Count(e.in.Stored(id), streamtest.KindRecords) == 5
	})
	e.waitAcked(t, id, len(e.in.Stored(id)))
	if got := transcriptOf(); got == opencode.ExportFailed {
		t.Fatalf("TRANSCRIPT = %q before any export failed", got)
	}
	full, err := os.ReadFile(streamtest.OpenCodeFixture(t, "v1_3.json"))
	if err != nil {
		t.Fatal(err)
	}
	o.ExportData(t, id, full[:len(full)/2]) // cut short: not JSON
	o.TouchDB(t)
	streamtest.WaitFor(t, "list to say the export failed", func() bool { return transcriptOf() == opencode.ExportFailed })
	o.ExportData(t, id, full)
	o.TouchDB(t)
	streamtest.WaitFor(t, "list to stop saying the export failed", func() bool { return transcriptOf() != opencode.ExportFailed })
	if stderr, err := stop(); err != nil {
		t.Fatalf("attach: %v\n%s", err, stderr)
	}
	if got := transcriptOf(); got != transcriptAllSent {
		t.Fatalf("TRANSCRIPT once stopped = %q, want %q", got, transcriptAllSent)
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
