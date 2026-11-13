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
// Ctrl-C, which leaves the stream open; list shows it with the others.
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

	var out, errout bytes.Buffer
	if err := Run(t.Context(), []string{listCmd}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatalf("list: %v\n%s", err, errout.String())
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(lines) != 2 || strings.Fields(lines[0])[0] != "droid:"+streamtest.ResumedDroidID || strings.Fields(lines[1])[0] != "pi:"+streamtest.FakePiID {
		t.Fatalf("list printed\n%s\nwant droid:%s, then pi:%s\n%s", out.String(), streamtest.ResumedDroidID, streamtest.FakePiID, errout.String())
	}

	streamtest.AppendTo(t, file, streamtest.DroidAssistantLine+"\n")
	stop := e.attach(t, "droid:"+streamtest.ResumedDroidID[:20])
	streamtest.WaitFor(t, "the Droid session's records", func() bool {
		return streamtest.Count(e.in.Stored(streamtest.ResumedDroidID), streamtest.KindRecords) == 2
	})
	stderr, err := stop()
	if err != nil {
		t.Fatalf("attach: %v\n%s", err, stderr)
	}
	if got := e.in.Stored(streamtest.ResumedDroidID); got[0] != streamtest.KindOpen || slices.Contains(got, streamtest.KindClose) {
		t.Fatalf("stored %v, want the session opened with its records and not closed\n%s", got, stderr)
	}
	if log := streamtest.StatusLogs(t, e.repo); !strings.Contains(log, "attached to Droid session "+streamtest.ResumedDroidID) {
		t.Errorf("attach does not say which Droid session it attached:\n%s", log)
	}
}
