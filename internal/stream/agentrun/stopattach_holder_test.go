package agentrun_test

import (
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

func TestHoldSessionHelper(t *testing.T) { streamtest.HoldHelper(t) }

// StopAttach stops the attach holding a session (on every system), leaving
// its stream open; on Windows a close is refused and the attach left as is.
func TestStopAttachStopsTheHolder(t *testing.T) {
	repo := t.TempDir()
	const id = "e5e5e5e5-e5e5-4e5e-8e5e-e5e5e5e5e5e5"
	streamtest.HoldSession(t, repo, id, agentrun.AttachHolder)
	if runtime.GOOS == "windows" {
		_, _, err := agentrun.StopAttach(repo, "claude", id, true, 10*time.Second)
		if err == nil || !strings.Contains(err.Error(), "isn't supported on Windows") {
			t.Fatalf("close: err = %v, want it refused", err)
		}
	}
	h, opened, err := agentrun.StopAttach(repo, "claude", id, false, 10*time.Second)
	if err != nil || !opened || h.PID == 0 {
		t.Fatalf("stop: holder %+v, opened %v, err %v", h, opened, err)
	}
	if _, _, err := agentrun.StopAttach(repo, "claude", id, false, time.Second); err == nil || !strings.Contains(err.Error(), "not being streamed") {
		t.Fatalf("stop again: err = %v, want the session no longer streamed", err)
	}
}
