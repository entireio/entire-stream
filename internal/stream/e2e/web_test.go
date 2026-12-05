package e2e

import (
	"testing"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// waitControl waits for session id's control: off with reason, or on for
// reason "".
func (r *rig) waitControl(id, reason string) {
	r.t.Helper()
	what := "control off: " + reason
	if reason == "" {
		what = "control on"
	}
	streamtest.WaitFor(r.t, what, func() bool {
		on, got := r.model.Control(id)
		return on == (reason == "") && got == reason
	})
}

// openSession opens the session on the model as its transcript stream
// would: the host registers before Claude's first turn, and a test that
// checks control before any turn needs the registration through.
func (r *rig) openSession() string {
	r.t.Helper()
	id := r.sessionID()
	r.model.OpenSession(id, streamtest.Owner)
	return id
}

// The page waits for the first turn's mode; a turn in bypass, or in a mode
// the page doesn't act in, makes it watch only, mid-session too.
func TestConsoleWebControlFollowsTheMode(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{
		Turns: map[string][]streamtest.FakeStep{"*": {{Text: "ok"}}},
		Modes: map[string]string{"risky": "bypassPermissions", "odd": "dontAsk"},
	})
	x := r.start("claude", "--console")
	x.see(startNotice)
	id := r.openSession()
	r.waitControl(id, "waiting_for_mode")
	x.send("risky")
	r.waitControl(id, "bypass")
	x.send("odd")
	r.waitControl(id, "unknown_mode")
	x.send("/exit")
	if code := x.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
}

// Launched with --dangerously-skip-permissions, Claude starts and runs; the
// page waits for a mode, then watches only once the turn reports bypass.
func TestConsoleBypassAtLaunchWatchesOnly(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{PermissionMode: "bypassPermissions", Turns: map[string][]streamtest.FakeStep{"*": {{Text: "done"}}}})
	x := r.start("claude", "--console", "--", "--dangerously-skip-permissions")
	x.see(startNotice)
	id := r.openSession()
	r.waitControl(id, "waiting_for_mode")
	x.send("go")
	x.see("done")
	r.waitControl(id, "bypass")
	x.send("/exit")
	if code := x.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
}
