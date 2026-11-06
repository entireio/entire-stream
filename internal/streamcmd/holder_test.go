package streamcmd

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// holdEnv makes TestHoldSessionHelper, run as a process of its own, claim
// a session: "<state dir>\n<session ID>\n<holder>".
const holdEnv = "ENTIRE_STREAM_TEST_HOLD"

// TestHoldSessionHelper is not a test: run with holdEnv set, it claims the
// session as another `entire stream` would, says "held" and keeps it until
// its stdin closes.
func TestHoldSessionHelper(t *testing.T) {
	spec, ok := os.LookupEnv(holdEnv)
	if !ok {
		t.Skip("a helper process for TestSessionStreamedByAnotherRunNamesIt")
	}
	parts := strings.SplitN(spec, "\n", 3)
	c := livestream.NewClient(livestream.Config{StateDir: parts[0], Holder: parts[2]})
	defer c.Close()
	if err := c.Claim(parts[1]); err != nil {
		t.Fatal(err)
	}
	fmt.Println("held")
	_, _ = io.Copy(io.Discard, os.Stdin) //nolint:errcheck // stdin closing is the signal
}

// holdSession runs a process of its own that claims session id in the
// checkout dir's stream state as holder, until the test ends. It returns
// its pid.
func holdSession(t *testing.T, dir, id, holder string) int {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestHoldSessionHelper$")
	cmd.Env = append(os.Environ(), holdEnv+"="+filepath.Join(dir, streamsDir)+"\n"+id+"\n"+holder)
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
	t.Cleanup(func() {
		_ = stdin.Close()
		_ = cmd.Wait() //nolint:errcheck // it exits once its stdin closes
	})
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || line != "held\n" {
		t.Fatalf("the holder said %q, %v", line, err)
	}
	return cmd.Process.Pid
}

// A session another run streams fails, before claude starts and before the
// credentials are checked, with a SessionStreamedError naming that run (its
// command and pid, from the session's lock); the terminal gets only that
// line, and the refusal with the lock file goes to the session's log.
func TestSessionStreamedByAnotherRunNamesIt(t *testing.T) {
	dir := checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	const id = "77777777-7777-4777-8777-777777777777"
	pid := holdSession(t, dir, id, "entire stream claude")
	ran := filepath.Join(t.TempDir(), "ran")
	fake := script(t, "claude", "touch '"+ran+"'\n")
	var term syncBuffer
	start := time.Now()
	err = Run(t.Context(), append(claudeCommand(t, dir, fake), "--", "--resume", id), strings.NewReader(""), &term, &term)

	streamed, ok := errors.AsType[*SessionStreamedError](err)
	if !ok || !errors.Is(err, livestream.ErrSessionLocked) {
		t.Fatalf("err = %v, want a *SessionStreamedError", err)
	}
	if h := streamed.Holder; streamed.SessionID != id || h.PID != pid || h.Command != "entire stream claude" || h.Since.Before(start.Add(-time.Minute)) {
		t.Errorf("SessionStreamedError = %+v, want session %s held by pid %d (entire stream claude)", streamed, id, pid)
	}
	if want := fmt.Sprintf("session %s is already being streamed by pid %d (entire stream claude): stop that one first, or stream another session", id, pid); err.Error() != want {
		t.Errorf("err = %q, want %q", err.Error(), want)
	}
	if term.String() != "" {
		t.Errorf("the terminal got status:\n%s", term.String())
	}
	if _, err := os.Stat(ran); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("claude ran: %v", err)
	}
	log, err := os.ReadFile(filepath.Join(repo, logsDir, "claude-"+id+".log"))
	lock := filepath.Join(repo, streamsDir, id+".lock")
	if err != nil || !strings.Contains(string(log), "not streaming: claim live stream "+id+": ") || !strings.Contains(string(log), lock) ||
		!strings.Contains(string(log), fmt.Sprintf("held by pid %d (entire stream claude)", pid)) {
		t.Errorf("the session's log = %q, %v; want the refusal with %s and its holder", log, err, lock)
	}
}
