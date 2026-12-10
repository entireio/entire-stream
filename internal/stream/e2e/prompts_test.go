//go:build unix

//nolint:goconst // the tests' literal inputs and outputs, as written
package e2e

import (
	"slices"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// pageReady starts a console whose page may act: the session open, one
// turn from the terminal in a mode that asks, control on.
func pageReady(t *testing.T, sc streamtest.ClaudeScenario) (*rig, *run, string) {
	t.Helper()
	r := newRig(t, sc)
	x := r.start("claude", "--console")
	x.see(startNotice)
	id := r.openSession()
	x.send("hello")
	x.see("hello back")
	r.waitControl(id, "")
	return r, x, id
}

// waitPrompt waits for page prompt seq's state (and why, when cancelled).
func (r *rig) waitPrompt(id string, seq int64, state, why string) {
	r.t.Helper()
	streamtest.WaitFor(r.t, "prompt "+state+" "+why, func() bool {
		s, w, _ := r.model.PromptState(id, seq)
		return s == state && w == why
	})
}

// pageTurns is a scenario of turns with the first one's, "hello".
func pageTurns(m map[string][]streamtest.FakeStep) streamtest.ClaudeScenario {
	m["hello"] = []streamtest.FakeStep{{Text: "hello back"}}
	return streamtest.ClaudeScenario{Turns: m}
}

// The page's prompt runs as a typed one: shown as the page's, line breaks
// as ⏎, read by the turn it starts; Claude gets it whole.
func TestConsolePagePromptRuns(t *testing.T) {
	r, x, id := pageReady(t, pageTurns(map[string][]streamtest.FakeStep{"fix the build\nnow": {{Text: "fixed it"}}}))
	if answer := r.page(id, "prompts", `{"text":"fix the build\nnow"}`); !strings.Contains(answer, `"state":"waiting"`) {
		t.Fatalf("prompt: %s", answer)
	}
	x.see("From the page: fix the build⏎now")
	x.see("fixed it")
	r.waitPrompt(id, 1, "read", "")
	x.send("/exit")
	if code := x.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
	if got := prompts(r); !slices.Contains(got, "fix the build\nnow") {
		t.Fatalf("Claude read %q", got)
	}
}

// A command the page may not send is refused and never reaches Claude;
// /model goes through; /exit from the page ends the session.
func TestConsolePageCommands(t *testing.T) {
	r, x, id := pageReady(t, pageTurns(map[string][]streamtest.FakeStep{"/model opus": {{Text: "model set"}}}))
	r.page(id, "prompts", `{"text":"/config set x"}`)
	r.waitPrompt(id, 1, "cancelled", "refused")
	x.see("From the page: /config was refused")
	r.page(id, "prompts", `{"text":"/model opus"}`)
	x.see("model set")
	r.waitPrompt(id, 2, "read", "") // the fake starts a turn for it
	r.page(id, "prompts", `{"text":"/exit"}`)
	x.see("The session's page sent /exit: ending the session")
	if code := x.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
	if state, why, _ := r.model.PromptState(id, 3); state != "cancelled" || why != "exit" {
		t.Fatalf("/exit: %s %s", state, why)
	}
	for _, p := range prompts(r) { // what Claude read
		if strings.Contains(p, "/config") || strings.Contains(p, "/exit") {
			t.Fatalf("Claude got %q", p)
		}
	}
}

// The page's Stop of its prompt stops the turn that took it in, by web.
func TestConsolePageStopsItsPrompt(t *testing.T) {
	r, x, id := pageReady(t, pageTurns(map[string][]streamtest.FakeStep{"long": {{Tool: "Bash", Input: "sleep 600", Block: true}}}))
	r.page(id, "prompts", `{"text":"long"}`)
	r.waitPrompt(id, 1, "read", "")
	_, _, turn := r.model.PromptState(id, 1)
	streamtest.WaitFor(t, "its turn running", func() bool { return r.model.RunningTurn(id) == turn })
	if answer := r.page(id, "stop", `{"prompt_seq":1}`); !strings.Contains(answer, `"seq":2`) {
		t.Fatalf("stop: %s", answer)
	}
	x.see("(interrupted)")
	streamtest.WaitFor(t, "the turn to end by web", func() bool {
		return strings.Contains(r.lastBody(id, "turn.end"), `"by":"web"`)
	})
	x.send("/exit")
	if code := x.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
}

// A page prompt whose turn reports bypass is stopped at its start and
// cancelled (bypass); the page then watches only.
func TestConsolePagePromptInBypassIsStopped(t *testing.T) {
	sc := pageTurns(map[string][]streamtest.FakeStep{"risky": {{Tool: "Bash", Input: "sleep 600", Block: true}}})
	sc.Modes = map[string]string{"risky": "bypassPermissions"}
	r, x, id := pageReady(t, sc)
	r.page(id, "prompts", `{"text":"risky"}`)
	r.waitPrompt(id, 1, "cancelled", "bypass")
	x.see("the page's prompt was stopped")
	x.see("(interrupted)")
	r.waitControl(id, "bypass")
	x.send("/exit")
	if code := x.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
}

// A prompt the page sends while a turn runs is held (claimed) until that
// turn ends, then runs as a turn of its own.
func TestConsolePagePromptWaitsForTheTurn(t *testing.T) {
	r, x, id := pageReady(t, pageTurns(map[string][]streamtest.FakeStep{
		"slow": {{Tool: "Bash", Input: "sleep 600", Block: true}},
		"next": {{Text: "next done"}},
	}))
	x.send("slow")
	streamtest.WaitFor(t, "the slow turn", func() bool { return r.model.RunningTurn(id) != "" })
	slow := r.model.RunningTurn(id)
	r.page(id, "prompts", `{"text":"next"}`)
	r.waitPrompt(id, 1, "claimed", "")
	if got := prompts(r); slices.Contains(got, "next") {
		t.Fatalf("written mid-turn: Claude read %q", got)
	}
	r.page(id, "stop", `{"turn_id":"`+slow+`"}`)
	x.see("(interrupted)")
	x.see("From the page: next")
	x.see("next done")
	r.waitPrompt(id, 1, "read", "")
	if _, _, turn := r.model.PromptState(id, 1); turn == slow || turn == "" {
		t.Fatalf("read by turn %q, the slow one %q", turn, slow)
	}
	x.send("/exit")
	if code := x.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
}
