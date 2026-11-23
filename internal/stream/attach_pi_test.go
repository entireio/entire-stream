package stream

import (
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/sessionsource"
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

// A Pi transcript deleted while attach streams it ends the attach, without
// Ctrl-C: nothing more can be streamed. The error says the transcript is
// gone, not that a new stream starts, and is said once.
func TestAttachEndsWhenTheTranscriptIsDeleted(t *testing.T) {
	e := newAttachEnv(t)
	file := streamtest.WritePiSession(t, e.piHome, e.repo)
	streamtest.AppendTo(t, file, streamtest.PiAssistantLine+"\n")

	var stderr streamtest.SyncBuffer
	done := make(chan error, 1)
	go func() {
		done <- Run(t.Context(), []string{attachCmd, "pi:" + streamtest.FakePiID}, strings.NewReader(""), &stderr, &stderr)
	}()
	streamtest.WaitFor(t, "the Pi session's records", func() bool { return slices.Contains(e.in.Stored(streamtest.FakePiID), "records") })
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	var err error
	select {
	case err = <-done:
	case <-time.After(20 * time.Second):
		t.Fatalf("attach still runs after its transcript was deleted\n%s", streamtest.StatusLogs(t, e.repo))
	}
	if !errors.Is(err, sessionsource.ErrTranscriptGone) || !strings.HasPrefix(err.Error(), "streaming stopped: ") {
		t.Fatalf("err = %v, want streaming stopped: the transcript gone\n%s", err, stderr.String())
	}
	if strings.Contains(err.Error(), "starting a new stream") || strings.Contains(streamtest.StatusLogs(t, e.repo), "starting a new stream") {
		t.Errorf("a deleted transcript reads as a new stream:\nerr: %v\n%s", err, streamtest.StatusLogs(t, e.repo))
	}
	if strings.Contains(stderr.String(), sessionsource.ErrTranscriptGone.Error()) {
		t.Errorf("the stop is printed besides the error:\n%s", stderr.String())
	}
}
