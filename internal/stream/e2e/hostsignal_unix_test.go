//go:build unix

//nolint:goconst // the tests' literal inputs and outputs, as written
package e2e

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// The host told to end (SIGTERM, as a logout or `kill` sends it) mid-turn,
// its terminal attached: it ends the session as /exit does. Claude's turn
// is stopped and Claude ends, entire-api gets the ended state, the terminal
// hears the end and its command exits 0, and no host, Claude or socket is
// left.
func TestConsoleHostTerminatedEndsTheSession(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{
		"wait": {{Tool: "Bash", Input: "sleep 60", Block: true}},
	}})
	x := r.start("claude", "--console")
	x.see(startNotice)
	x.send("wait")
	x.see("* Bash sleep 60")
	id := r.sessionID()
	r.waitKind(id, "turn.start")
	claude := r.claude.PID()
	host := r.hostPID(id)
	if err := syscall.Kill(host, syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if code := x.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
	var st struct {
		Phase string `json:"phase"`
	}
	if err := json.Unmarshal(r.model.State(id), &st); err != nil || st.Phase != "ended" {
		t.Fatalf("last host/state %s", r.model.State(id))
	}
	if !slices.Contains(r.kinds(id), "turn.end") {
		t.Fatalf("control log %v: the running turn never ended", r.kinds(id))
	}
	streamtest.WaitFor(t, "the host and claude to be gone", func() bool { return !running(host) && !running(claude) })
	left, err := filepath.Glob(filepath.Join(os.TempDir(), "entire-stream*", "*.sock"))
	if err != nil {
		t.Fatal(err)
	}
	if len(left) > 0 {
		t.Fatalf("left behind: %q", left)
	}
}
