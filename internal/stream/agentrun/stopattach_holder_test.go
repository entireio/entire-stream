package agentrun_test

import (
	"bufio"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

func TestHoldSessionHelper(t *testing.T) { streamtest.HoldHelper(t) }

// holdReaped runs streamtest's hold helper as an attach holding session id
// in repo, and reaps it once it exits, as a real attach's parent does (a
// detached one's is init): a holder left a zombie would still read as
// running.
func holdReaped(t *testing.T, repo, id string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestHoldSessionHelper$")
	cmd.Env = append(os.Environ(), "ENTIRE_STREAM_TEST_HOLD="+filepath.Join(repo, agentrun.StreamsDir)+"\n"+id+"\n"+agentrun.AttachHolder)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || line != "held\n" {
		t.Fatalf("the holder said %q, %v", line, err)
	}
	go func() { _ = cmd.Wait() }()                                  //nolint:errcheck // reaped, whatever ended it
	t.Cleanup(func() { _ = stdin.Close(); _ = cmd.Process.Kill() }) //nolint:errcheck // gone already, mostly
}

// StopAttach stops the attach holding a session (on every system), leaving
// its stream open; on Windows a close is refused and the attach left as is.
func TestStopAttachStopsTheHolder(t *testing.T) {
	repo := t.TempDir()
	const id = "e5e5e5e5-e5e5-4e5e-8e5e-e5e5e5e5e5e5"
	holdReaped(t, repo, id)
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
	// Windows lets go of a dead process's locks a moment after it exits.
	streams, err := agentrun.OpenStreams(repo)
	if err != nil {
		t.Fatal(err)
	}
	defer streams.Close()
	streamtest.WaitFor(t, "the session's lock free", func() bool {
		_, held := livestream.HeldBy(streams, id)
		return !held
	})
	if _, _, err := agentrun.StopAttach(repo, "claude", id, false, time.Second); err == nil || !strings.Contains(err.Error(), "not being streamed") {
		t.Fatalf("stop again: err = %v, want the session no longer streamed", err)
	}
}
