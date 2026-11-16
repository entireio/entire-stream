package stream

import (
	"bytes"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// attach droid:<id prefix> streams the checkout's Droid session until
// Ctrl-C, which leaves the stream open; list then shows it, its streamer
// stopped and all sent, and not the checkout's never-streamed Pi session.
func TestAttachAndListDroid(t *testing.T) {
	e := newAttachEnv(t)
	home := os.Getenv(streamtest.DroidHomeEnv)
	now := time.Now()
	file := streamtest.WriteDroidSession(t, home, e.repo, streamtest.ResumedDroidID, now.Add(-time.Minute))
	streamtest.WriteDroidSession(t, home, "/elsewhere", streamtest.FakeDroidID, now)
	piFile := streamtest.WritePiSession(t, e.piHome, e.repo)
	if err := os.Chtimes(piFile, now.Add(-time.Hour), now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}

	streamtest.AppendTo(t, file, streamtest.DroidAssistantLine+"\n")
	stop := e.attach(t, "droid:"+streamtest.ResumedDroidID[:20])
	streamtest.WaitFor(t, "the Droid session's records", func() bool {
		return streamtest.Count(e.in.Stored(streamtest.ResumedDroidID), streamtest.KindRecords) == 2
	})
	e.waitAcked(t, streamtest.ResumedDroidID, len(e.in.Stored(streamtest.ResumedDroidID)))
	stderr, err := stop()
	if err != nil {
		t.Fatalf("attach: %v\n%s", err, stderr)
	}
	if got := e.in.Stored(streamtest.ResumedDroidID); got[0] != streamtest.KindOpen || slices.Contains(got, streamtest.KindClose) {
		t.Fatalf("stored %v, want the session opened with its records and not closed\n%s", got, stderr)
	}
	// list shows the attached Droid session, not the never-streamed Pi one.
	var out, errout bytes.Buffer
	if err := Run(t.Context(), []string{listCmd}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatalf("list: %v\n%s", err, errout.String())
	}
	if rows := listRows(t, out.String()); len(rows) != 1 || strings.Fields(rows[0])[0] != "droid:"+streamtest.ResumedDroidID || listCells(rows[0])[3] != streamerStopped || listCells(rows[0])[5] != transcriptAllSent {
		t.Fatalf("list printed\n%s\nwant only droid:%s, stopped, all sent\n%s", out.String(), streamtest.ResumedDroidID, errout.String())
	}
	if log := streamtest.StatusLogs(t, e.repo); !strings.Contains(log, "attached to Droid session "+streamtest.ResumedDroidID) {
		t.Errorf("attach does not say which Droid session it attached:\n%s", log)
	}
}
