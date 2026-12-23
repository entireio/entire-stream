package agentrun_test

import (
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

func TestHoldSessionHelper(t *testing.T) { streamtest.HoldHelper(t) }

// stop signals no process: it leaves a request for the attach named in the
// session's lock. A holder that doesn't read requests (here, one that
// isn't an attach at all, recorded as one) is left running, and stop says
// it didn't stop, on every system.
func TestStopSignalsNoProcess(t *testing.T) {
	repo := t.TempDir()
	const id = "e5e5e5e5-e5e5-4e5e-8e5e-e5e5e5e5e5e5"
	pid := streamtest.HoldSession(t, repo, id, agentrun.AttachHolder)
	_, _, err := agentrun.StopAttach(repo, "claude", id, true, time.Second)
	if err == nil || !strings.Contains(err.Error(), "didn't stop") {
		t.Fatalf("err = %v, want stop to say the attach didn't stop", err)
	}
	if !running(pid) {
		t.Fatal("stop ended the holder's process")
	}
}
