//go:build unix

//nolint:goconst // the tests' literal inputs and outputs, as written
package e2e

import (
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// webControlNotice is what the terminals say once the page can control
// the session (the first time control is on: its poll works and the mode
// lets the page act).
const webControlNotice = "- This session can also be controlled from its page on entire.com."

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
	if code := x.exit(); code != 0 || strings.Contains(x.out.String(), webControlNotice) {
		t.Fatalf("exit %d (the page never could control it, so no notice); printed:\n%s", code, x.out)
	}
}

// Launched with --dangerously-skip-permissions, Claude starts and runs; the
// page waits for a mode, then watches only once the turn reports bypass;
// the terminal never says the page can control the session.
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
	if code := x.exit(); code != 0 || strings.Contains(x.out.String(), webControlNotice) {
		t.Fatalf("exit %d (in bypass the page can only End: no notice); printed:\n%s", code, x.out)
	}
}

// page posts the page's write and fails the test on anything but 200.
func (r *rig) page(id, route, body string) string {
	r.t.Helper()
	status, answer, err := r.model.Page(id, route, body)
	if err != nil || status != 200 {
		r.t.Fatalf("page %s: %d %s %v", route, status, answer, err)
	}
	return answer
}

// lastBody is the body of the last event of kind in session id's control
// log.
func (r *rig) lastBody(id, kind string) string {
	r.t.Helper()
	log := r.model.Log(id)
	for i := len(log) - 1; i >= 0; i-- {
		if log[i].Kind == kind {
			return string(log[i].Body)
		}
	}
	r.t.Fatalf("no %s in %v", kind, r.kinds(id))
	return ""
}

// In a mode that asks, the page may act once the host's poll works; its
// Stop interrupts the running turn, which ends by web, and the terminal
// says the page stopped it.
func TestConsolePageStopsTheTurn(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{
		"long": {{Tool: "Bash", Input: "sleep 600", Block: true}},
	}})
	x := r.start("claude", "--console")
	x.see(startNotice)
	id := r.openSession()
	x.send("long")
	r.waitControl(id, "")
	var turn string
	streamtest.WaitFor(t, "the running turn", func() bool { turn = r.model.RunningTurn(id); return turn != "" })
	if answer := r.page(id, "stop", `{"turn_id":"`+turn+`"}`); !strings.Contains(answer, `"seq":1`) {
		t.Fatalf("stop: %s", answer)
	}
	x.see("The session's page stopped the turn")
	x.see("(interrupted)")
	r.waitKind(id, "turn.end")
	if got := r.lastBody(id, "turn.end"); !strings.Contains(got, `"by":"web"`) {
		t.Fatalf("turn.end %s", got)
	}
	x.send("/exit")
	if code := x.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
}

// The page's Allow answers Claude's request as y would, once, via web; the
// terminal shows the request answered.
func TestConsolePageAnswersAPermission(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{
		"edit": {{Tool: "Bash", Input: "touch x", Ask: true}, {Text: "edited"}},
	}})
	x := r.start("claude", "--console")
	x.see(startNotice)
	id := r.openSession()
	x.send("edit")
	r.waitControl(id, "")
	var req string
	streamtest.WaitFor(t, "the request on entire-api", func() bool { req = r.model.PendingRequest(id); return req != "" })
	r.page(id, "permissions/"+req+"/propose", `{"decision":"allow"}`)
	x.see("Answered on the session's page")
	x.see("edited")
	r.waitKind(id, "permission.answered")
	if got := r.lastBody(id, "permission.answered"); !strings.Contains(got, `"via":"web"`) || !strings.Contains(got, `"decision":"allow"`) {
		t.Fatalf("answered %s", got)
	}
	x.send("/exit")
	if code := x.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
}

// End from the page ends the session in watch-only too (bypass here), as
// /exit does.
func TestConsolePageEndsInWatchOnly(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{PermissionMode: "bypassPermissions", Turns: map[string][]streamtest.FakeStep{"*": {{Text: "done"}}}})
	x := r.start("claude", "--console", "--", "--dangerously-skip-permissions")
	x.see(startNotice)
	id := r.openSession()
	x.send("go")
	x.see("done")
	r.waitControl(id, "bypass")
	streamtest.WaitFor(t, "the host's poll to park", func() bool { return r.model.Parked(id) == 1 })
	r.page(id, "end", `{}`)
	x.see("Ended from the session's page")
	if code := x.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
	pid := r.claude.PID()
	streamtest.WaitFor(t, "claude to exit", func() bool { return !running(pid) })
}

// /exit while the host's poll is parked ends at once: end() stops the
// poller, nothing waits for the long-poll's 20 s.
func TestConsoleExitWithAParkedPoll(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{"*": {{Text: "ok"}}}})
	x := r.start("claude", "--console")
	x.see(startNotice)
	id := r.openSession()
	streamtest.WaitFor(t, "the host's poll to park", func() bool { return r.model.Parked(id) == 1 })
	start := time.Now()
	x.send("/exit")
	if code := x.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
	if took := time.Since(start); took > 10*time.Second {
		t.Fatalf("/exit took %v with a parked poll", took)
	}
	streamtest.WaitFor(t, "the parked poll to end", func() bool { return r.model.Parked(id) == 0 })
}

// On a console server without host/commands/claim (trail A's), the page stays
// watch-only (not_supported, bypass included) and the terminals say
// nothing about it, nor that the page can control the session. While no
// poll has worked (here every poll fails), bypass is not_supported too, so
// the page's End is refused: the host wouldn't take it. A poll answered by
// a cell that doesn't hold the repo is not that: the host refreshes its
// target, the page may act, and the terminals say so.
func TestConsoleWithoutHostCommands(t *testing.T) {
	t.Run("no commands route", func(t *testing.T) {
		r := newRig(t, streamtest.ClaudeScenario{PermissionMode: "bypassPermissions", Turns: map[string][]streamtest.FakeStep{"*": {{Text: "ok"}}}})
		r.model.NoCommands()
		x := r.start("claude", "--console", "--", "--dangerously-skip-permissions")
		x.see(startNotice)
		id := r.openSession()
		x.send("hello")
		x.see("ok")
		r.waitKind(id, "turn.end")
		r.waitPoll(http.StatusNotFound)
		r.waitControl(id, "not_supported")
		x.send("/exit")
		if code := x.exit(); code != 0 {
			t.Fatalf("exit %d; printed:\n%s", code, x.out)
		}
		if out := x.out.String(); strings.Contains(out, "host/commands/claim") || strings.Contains(out, webControlNotice) {
			t.Fatalf("the terminal mentions the poll or control:\n%s", out)
		}
	})
	t.Run("no poll has worked yet, in bypass", func(t *testing.T) {
		r := newRig(t, streamtest.ClaudeScenario{PermissionMode: "bypassPermissions", Turns: map[string][]streamtest.FakeStep{"*": {{Text: "ok"}}}})
		r.model.ElsewhereCommands(1 << 30) // every poll fails; the page's routes answer
		x := r.start("claude", "--console", "--", "--dangerously-skip-permissions")
		x.see(startNotice)
		id := r.openSession()
		x.send("hello")
		x.see("ok")
		r.waitKind(id, "turn.end")
		r.waitControl(id, "not_supported")
		if status, answer, err := r.model.Page(id, "end", `{}`); err != nil || status != http.StatusConflict || !strings.Contains(answer, "not_supported") {
			t.Fatalf("the page's End: %d %s %v, want 409 not_supported", status, answer, err)
		}
		x.send("/exit")
		if code := x.exit(); code != 0 {
			t.Fatalf("exit %d; printed:\n%s", code, x.out)
		}
		if strings.Contains(x.out.String(), webControlNotice) {
			t.Fatalf("the terminal says the page can control the session:\n%s", x.out)
		}
	})
	t.Run("not in the region", func(t *testing.T) {
		r := newRig(t, streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{"*": {{Text: "ok"}}}})
		r.model.ElsewhereCommands(1)
		x := r.start("claude", "--console")
		x.see(startNotice)
		id := r.openSession()
		x.send("hello")
		r.waitControl(id, "")
		x.see(webControlNotice)
		notFound, ok := r.pollAt(http.StatusNotFound), r.pollAt(http.StatusOK)
		if notFound < 0 || ok < notFound {
			t.Fatalf("polls: a 404 at %d, the first 200 at %d; want the 404 first", notFound, ok)
		}
		x.send("/exit")
		if code := x.exit(); code != 0 {
			t.Fatalf("exit %d; printed:\n%s", code, x.out)
		}
	})
}

// pollAt is the index among the model's calls of the first poll answered
// status, or -1.
func (r *rig) pollAt(status int) int {
	return slices.IndexFunc(r.model.Calls(), func(c streamtest.ModelCall) bool { return c.Route == "commands/claim" && c.Status == status })
}

// waitPoll waits for a poll answered status.
func (r *rig) waitPoll(status int) {
	r.t.Helper()
	streamtest.WaitFor(r.t, "a poll answered "+strconv.Itoa(status), func() bool { return r.pollAt(status) >= 0 })
}
