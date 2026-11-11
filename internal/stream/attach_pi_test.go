package stream

import (
	"slices"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// attach pi:<id prefix> streams the checkout's Pi session until Ctrl-C, which
// leaves the stream open.
func TestAttachPi(t *testing.T) {
	e := newAttachEnv(t)
	file := streamtest.WritePiSession(t, e.piHome, e.repo)
	streamtest.AppendTo(t, file, streamtest.PiAssistantLine+"\n")

	stop := e.attach(t, "pi:"+streamtest.FakePiID[:8]) // a prefix: the full ID is reported
	streamtest.WaitFor(t, "the Pi session's records", func() bool { return slices.Contains(e.in.Stored(streamtest.FakePiID), "records") })
	stderr, err := stop()
	if err != nil {
		t.Fatalf("attach: %v\n%s", err, stderr)
	}
	got := e.in.Stored(streamtest.FakePiID)
	if len(got) == 0 || got[0] != streamtest.KindOpen || slices.Contains(got, streamtest.KindClose) {
		t.Fatalf("stored %v, want the session opened with its records and not closed\n%s", got, stderr)
	}
	if log := streamtest.StatusLogs(t, e.repo); !strings.Contains(log, "attached to Pi session "+streamtest.FakePiID) {
		t.Errorf("attach does not say which Pi session it attached:\n%s", log)
	}
}
