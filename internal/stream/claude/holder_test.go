package claude

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// TestHoldSessionHelper is not a test: streamtest.HoldSession runs it as a
// process of its own that holds a session (streamtest.HoldHelper).
func TestHoldSessionHelper(t *testing.T) { streamtest.HoldHelper(t) }

// A session another run streams fails, before claude starts and before the
// credentials are checked, with a SessionStreamedError naming that run (its
// command and pid, from the session's lock); the terminal gets only that
// line, and the refusal with the lock file goes to the session's log.
func TestSessionStreamedByAnotherRunNamesIt(t *testing.T) {
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	const id = "77777777-7777-4777-8777-777777777777"
	pid := streamtest.HoldSession(t, dir, id, "entire stream claude")
	ran := filepath.Join(t.TempDir(), "ran")
	fake := streamtest.Script(t, "claude", "touch '"+ran+"'\n")
	var term streamtest.SyncBuffer
	start := time.Now()
	claudeEnv(t, dir, fake)
	err = Run(t.Context(), []string{"--", "--resume", id}, strings.NewReader(""), &term, &term)

	streamed, ok := errors.AsType[*agentrun.SessionStreamedError](err)
	if !ok || !errors.Is(err, livestream.ErrSessionLocked) {
		t.Fatalf("err = %v, want a *SessionStreamedError", err)
	}
	if h := streamed.Holder; streamed.SessionID != id || h.PID != pid || h.Command != "entire stream claude" || h.Since.Before(start.Add(-time.Minute)) {
		t.Errorf("SessionStreamedError = %+v, want session %s held by pid %d (entire stream claude)", streamed, id, pid)
	}
	if want := fmt.Sprintf("session %s is already being streamed by pid %d: stop that one first, or stream another session", id, pid); err.Error() != want {
		t.Errorf("err = %q, want %q", err.Error(), want)
	}
	if term.String() != "" {
		t.Errorf("the terminal got status:\n%s", term.String())
	}
	if _, err := os.Stat(ran); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("claude ran: %v", err)
	}
	log, err := os.ReadFile(filepath.Join(repo, agentrun.LogsDir, "claude-"+id+".log"))
	lock := filepath.Join(repo, agentrun.StreamsDir, id+".lock")
	if err != nil || !strings.Contains(string(log), "not streaming: claim live stream "+id+": ") || !strings.Contains(string(log), lock) ||
		!strings.Contains(string(log), fmt.Sprintf("held by pid %d (entire stream claude)", pid)) {
		t.Errorf("the session's log = %q, %v; want the refusal with %s and its holder", log, err, lock)
	}
}
