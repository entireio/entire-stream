package stream

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/stream/opencode"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// A run of an OpenCode session (a fake opencode resuming it) streams it
// and closes it; list then shows it from its session log, stopped and all
// sent.
func TestRunAndListOpenCode(t *testing.T) {
	for _, version := range []string{streamtest.OpenCode1Version, streamtest.OpenCode2Version} {
		t.Run(version, func(t *testing.T) {
			e := newListEnv(t)
			o := streamtest.NewFakeOpenCode(t, version, "")
			t.Setenv("PATH", filepath.Dir(o.Bin)+string(os.PathListSeparator)+os.Getenv("PATH"))
			id := streamtest.OpenCode1ID // the fixtures' v1 exports: OpenCode 2 reads them too
			o.List(t, id+"@"+filepath.Join(e.repo, "sub")+"@1700000000000", "ses_elsewhere@/elsewhere@1700000000001")
			o.ExportAs(t, id, "v1_3.json")

			runOpenCode(t, id)
			if got := e.in.Stored(id); streamtest.Count(got, streamtest.KindRecords) == 0 || got[len(got)-1] != streamtest.KindClose {
				t.Fatalf("stored %v, want the session streamed and closed", got)
			}
			var out, errout bytes.Buffer
			if err := Run(t.Context(), []string{listCmd}, strings.NewReader(""), &out, &errout); err != nil {
				t.Fatalf("list: %v\n%s", err, errout.String())
			}
			if rows := listRows(t, out.String()); len(rows) != 1 || listCells(rows[0])[0] != opencode.Name+":"+id || listCells(rows[0])[3] != streamerStopped || listCells(rows[0])[5] != transcriptAllSent {
				t.Fatalf("list printed\n%s\nwant only opencode:%s, stopped, all sent\n%s", out.String(), id, errout.String())
			}
			if got, want := foldStored(t, e.in, id), convertFixture(t, "v1_3.json"); !bytes.Equal(got, want) {
				t.Fatalf("streamed records fold to\n%s\nwant\n%s", got, want)
			}
		})
	}
}

// runOpenCode runs `entire stream opencode -- --session id` to its end.
func runOpenCode(t *testing.T, id string) {
	t.Helper()
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), []string{opencode.Name, "--", "--session", id}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("entire stream opencode: %v\n%s", err, term.String())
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
func TestOpenCodeLongExport(t *testing.T) {
	e := newListEnv(t)
	o := streamtest.NewFakeOpenCode(t, streamtest.OpenCode1Version, "")
	t.Setenv("PATH", filepath.Dir(o.Bin)+string(os.PathListSeparator)+os.Getenv("PATH"))
	id := streamtest.OpenCode1ID
	o.List(t, id+"@"+e.repo+"@1700000000000")
	export := longExport(id)
	o.ExportData(t, id, export)
	runOpenCode(t, id)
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
	e := newListEnv(t)
	quit := filepath.Join(t.TempDir(), "quit")
	o := streamtest.NewFakeOpenCode(t, streamtest.OpenCode1Version, "while [ ! -f '"+quit+"' ]; do sleep 0.05; done\n")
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

	done := make(chan error, 1)
	var term streamtest.SyncBuffer
	go func() {
		done <- Run(t.Context(), []string{opencode.Name, "--", "--session", id}, strings.NewReader(""), &term, &term)
	}()
	streamtest.WaitFor(t, "the session's messages", func() bool {
		return streamtest.Count(e.in.Stored(id), streamtest.KindRecords) == 5
	})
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
	if err := os.WriteFile(quit, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("entire stream opencode: %v\n%s", err, term.String())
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

// list --unstreamed asks OpenCode for the checkout's sessions (its session
// list, as attach does), so one started in OpenCode alone is offered to
// attach: those in the checkout or a folder inside it, newest first, size
// unknown; not another folder's, and not once streamed. Plain list still
// runs nothing of OpenCode.
func TestListUnstreamedAsksOpenCode(t *testing.T) {
	e := newListEnv(t)
	o := streamtest.NewFakeOpenCode(t, streamtest.OpenCode1Version, "")
	t.Setenv("PATH", filepath.Dir(o.Bin)+string(os.PathListSeparator)+os.Getenv("PATH"))
	id, other := streamtest.OpenCode1ID, "ses_othersub"
	now := time.Now().UnixMilli()
	o.List(t,
		id+"@"+e.repo+"@"+strconv.FormatInt(now-60_000, 10),
		other+"@"+filepath.Join(e.repo, "sub")+"@"+strconv.FormatInt(now, 10),
		"ses_elsewhere@/elsewhere@"+strconv.FormatInt(now, 10))
	list := func(args ...string) string {
		t.Helper()
		var out, errout bytes.Buffer
		if err := Run(t.Context(), append([]string{listCmd}, args...), strings.NewReader(""), &out, &errout); err != nil {
			t.Fatalf("list %q: %v\n%s", args, err, errout.String())
		}
		if strings.Contains(errout.String(), "cannot list") {
			t.Fatalf("list %q stderr = %q", args, errout.String())
		}
		return out.String()
	}
	if got, want := unstreamedRefs(t, list("--unstreamed")), []string{opencode.Name + ":" + other, opencode.Name + ":" + id}; !slices.Equal(got, want) {
		t.Fatalf("list --unstreamed = %q, want %q", got, want)
	}
	if _, err := os.Stat(filepath.Join(e.repo, ".entire")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("list --unstreamed wrote .entire (opencode's output belongs in the system's temp folder): %v", err)
	}
	if out := list(); strings.Contains(out, opencode.Name+":") {
		t.Fatalf("list = %q, want none streamed (OpenCode not asked)", out)
	}
	o.ExportAs(t, id, "v1_3.json")
	runOpenCode(t, id)
	if got, want := unstreamedRefs(t, list("--unstreamed")), []string{opencode.Name + ":" + other}; !slices.Equal(got, want) {
		t.Fatalf("list --unstreamed after streaming %s = %q, want %q", id, got, want)
	}
}
