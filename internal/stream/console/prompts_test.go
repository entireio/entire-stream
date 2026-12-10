package console

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// The tests' page prompts.
const (
	testAlso     = "also"
	testModel    = "/model"
	testModelCmd = "/model opus"
	testCompact  = "/compact"
	testWork     = "work"
	testCost     = "/cost"
	testCostOut  = "Total cost: $0" // /cost's output
	testPollCall = "commands"       // the poll's name in a refusal (startPoller)
)

// pageRig is a host the page may act on, idle after one turn, with
// Claude's page allowlist.
func pageRig(t *testing.T) *hostRig {
	t.Helper()
	r := newHostRigWith(t, true, func(c *hostConfig) {
		c.PageAllow = []string{testCompact, testCost, testModel}
	})
	controlOn(r)
	r.do(evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}})
	r.send(t)
	r.shown()
	return r
}

func claimed(prompts ...livestream.HostPrompt) evCommands {
	return evCommands{0, true, livestream.HostCommands{Claimed: prompts}}
}

func page(seq int64, text string) livestream.HostPrompt {
	return livestream.HostPrompt{Seq: seq, Text: text}
}

func turnStart(mode string) evReport {
	return evReport{Report{Kind: ReportTurnStart, PermissionMode: mode}}
}

func turnEnd(reason TurnReason) evReport {
	return evReport{Report{Kind: ReportTurnEnd, Reason: reason}}
}

// prompts are the prompt reports among sent, in order.
func prompts(sent []string) []string {
	return slices.DeleteFunc(slices.Clone(sent), func(s string) bool { return !strings.HasPrefix(s, "prompt.") })
}

// takeOps returns what was written to the agent since the last call, as
// the agent's writer would take it.
func (r *hostRig) takeOps() []string {
	ops := r.ops()
	r.h.toAgent.mu.Lock()
	r.h.toAgent.items = nil
	r.h.toAgent.mu.Unlock()
	return ops
}

func stopPrompt(seq, promptSeq int64) evCommands {
	return evCommands{seq - 1, true, livestream.HostCommands{Cursor: seq, Commands: []livestream.HostCommand{
		cmd(seq, livestream.CommandStop, fmt.Sprintf(`{"prompt_seq":%d}`, promptSeq))}}}
}

// A claimed prompt, the agent idle, is written to it at once, as the page
// sent it (its indentation too); shown as the page's and reported sent
// once the write returned; then read by the turn it starts; done at that
// turn's end.
func TestHostWritesAPagePrompt(t *testing.T) {
	t.Parallel()
	r := pageRig(t)
	fix := page(5, "  fix the build")
	r.do(claimed(fix), claimed(fix))
	check(t, "to the agent", r.ops(), "prompt   fix the build  false")
	check(t, "shown before the write returned", r.shownNow())
	check(t, "reported before the write returned", prompts(r.send(t)))
	r.do(evPromptWritten{5})
	if !slices.Contains(r.shown(), "page_prompt:   fix the build") {
		t.Fatal("not shown once written")
	}
	check(t, "written", prompts(r.send(t)), `prompt.sent {"seq":5}`)
	r.do(turnStart(testMode))
	check(t, "its turn", prompts(r.send(t)), `prompt.read {"seq":5}`)
	r.do(turnEnd(TurnCompleted))
	if r.h.page.current != nil {
		t.Fatalf("kept %+v after its turn", r.h.page.current)
	}
}

// Prompts the page sends while a turn runs are held (claimed) until it
// ends, then written one at a time, in seq order, each starting its own
// turn after the last one's ended, each stoppable in its turn.
func TestHostHoldsPagePromptsSentMidTurn(t *testing.T) {
	t.Parallel()
	r := pageRig(t)
	r.do(evInput{wireMsg{Type: msgPrompt, Text: testWork}}, turnStart(testMode))
	r.takeOps()
	r.do(claimed(page(7, "second"), page(6, "first")))
	check(t, "mid-turn", r.takeOps())
	check(t, "reported mid-turn", prompts(r.send(t)))
	r.do(turnEnd(TurnCompleted))
	check(t, "after the turn", r.takeOps(), "prompt first  false")
	r.do(evPromptWritten{6}, turnStart(testMode))
	check(t, "first's turn", prompts(r.send(t)), `prompt.sent {"seq":6}`, `prompt.read {"seq":6}`)
	check(t, "while first's turn runs", r.takeOps())
	r.do(stopPrompt(1, 6))
	check(t, "first stopped", r.takeOps(), "interrupt   false")
	r.do(turnEnd(TurnInterrupted))
	check(t, "after first's turn", r.takeOps(), "prompt second  false")
	r.do(evPromptWritten{7}, turnStart(testMode), stopPrompt(2, 7))
	check(t, "second stopped", r.takeOps(), "interrupt   false")
	r.do(turnEnd(TurnInterrupted))
	sent := r.send(t)
	check(t, "second's reports", prompts(sent), `prompt.sent {"seq":7}`, `prompt.read {"seq":7}`)
	if !slices.Contains(sent, `turn.end {"by":"web","reason":"interrupted"}`) {
		t.Fatalf("second's turn not ended by web: %q", sent)
	}
	if r.h.page.current != nil || len(r.h.page.held) != 0 {
		t.Fatalf("current %+v, held %v", r.h.page.current, r.h.page.held)
	}
}

// A backlog of five is stoppable one by one: a held one is cancelled here
// (stopped) and never written; a written one is stopped at its turn's
// start, or in its turn.
func TestHostPagePromptBacklogStoppable(t *testing.T) {
	t.Parallel()
	r := pageRig(t)
	r.do(evInput{wireMsg{Type: msgPrompt, Text: testWork}}, turnStart(testMode))
	r.takeOps()
	r.do(claimed(page(1, "p1"), page(2, "p2"), page(3, "p3"), page(4, "p4"), page(5, "p5")))
	r.do(stopPrompt(10, 3))
	check(t, "held p3 stopped", prompts(r.send(t)), `prompt.cancelled {"seq":3,"why":"stopped"}`)
	r.do(turnEnd(TurnCompleted))
	check(t, "p1 written", r.takeOps(), "prompt p1  false")
	r.do(evPromptWritten{1}, stopPrompt(11, 1), turnStart(testMode))
	check(t, "p1 stopped at its start", r.takeOps(), "interrupt   false")
	r.do(turnEnd(TurnInterrupted))
	check(t, "p2 written", r.takeOps(), "prompt p2  false")
	r.do(evPromptWritten{2}, turnStart(testMode), stopPrompt(12, 2))
	check(t, "p2 stopped", r.takeOps(), "interrupt   false")
	r.do(turnEnd(TurnInterrupted))
	check(t, "p4 written, p3 skipped", r.takeOps(), "prompt p4  false")
	r.do(stopPrompt(13, 5))
	r.do(evPromptWritten{4}, turnStart(testMode), turnEnd(TurnCompleted))
	check(t, "nothing after p4", r.takeOps())
	check(t, "reports", prompts(r.send(t)),
		`prompt.sent {"seq":1}`, `prompt.read {"seq":1}`, `prompt.sent {"seq":2}`, `prompt.read {"seq":2}`,
		`prompt.cancelled {"seq":5,"why":"stopped"}`, `prompt.sent {"seq":4}`, `prompt.read {"seq":4}`)
}

// What the page may not send is refused and reported, never written: a
// command the terminal refuses, a page-only one, the console's /detach,
// one after a byte order mark, blank text, and any prompt while a
// permission request is open here (entire-api refuses those first; this
// is the safety net); /exit ends the session, in watch-only too; with
// control off here (the mode changed since the claim), web_off. /model
// goes through.
func TestHostPagePromptRefusals(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		text, why string
		ends, ask bool
	}{
		{text: "/CLEAR now", why: livestream.PromptRefused},
		{text: "/config\tset x", why: livestream.PromptRefused},
		{text: "\ufeff/config", why: livestream.PromptRefused},
		{text: "/unknown-future-cmd", why: livestream.PromptRefused},
		{text: "\ufeff/clear", why: livestream.PromptRefused},
		{text: "/detach", why: livestream.PromptRefused},
		{text: " \u2028\ufeff ", why: livestream.PromptRefused},
		{text: "go on", why: livestream.PromptRefused, ask: true},
		{text: testExit, why: livestream.PromptExit, ends: true},
		{text: testModelCmd},
	} {
		t.Run(tc.text, func(t *testing.T) {
			t.Parallel()
			r := pageRig(t)
			if tc.ask {
				r.do(turnStart(testMode), evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: testTool, Summary: "ls"}}})
				r.send(t)
				r.shown()
			}
			r.do(claimed(page(1, tc.text)))
			sent := r.send(t)
			if tc.why == "" {
				check(t, "to the agent", r.ops(), "prompt "+tc.text+"  false")
				return
			}
			if ops := r.ops(); len(ops) != 0 {
				t.Fatalf("to the agent: %q", ops)
			}
			check(t, "reported", prompts(sent), `prompt.cancelled {"seq":1,"why":"`+tc.why+`"}`)
			if tc.ask && !slices.Contains(r.shown(), "notice: "+noticeWebAsking) {
				t.Fatal("the terminal wasn't told")
			}
			if tc.ends {
				<-r.drv.Done()
			}
		})
	}
	r := pageRig(t)
	r.do(turnStart(modeBypass), turnEnd(TurnCompleted))
	r.send(t)
	r.do(claimed(page(2, "go")))
	check(t, "control off", prompts(r.send(t)), `prompt.cancelled {"seq":2,"why":"web_off"}`)
	r.do(claimed(page(3, testExit)))
	check(t, "/exit in watch-only", prompts(r.send(t)), `prompt.cancelled {"seq":3,"why":"exit"}`)
	<-r.drv.Done()
	if ops := r.ops(); len(ops) != 0 {
		t.Fatalf("to the agent: %q", ops)
	}
}

// A held prompt's own turn that starts in bypass is stopped at once,
// without the page-stop notice, and the prompt cancelled (bypass), never
// read; when the turn started before the write returned, it is reported
// sent, then cancelled, once the write returns. The page's next held
// prompt waits for the stopped turn's end, and is cancelled then: the
// page watches only in bypass.
func TestHostStopsABypassTurnOfAPagePrompt(t *testing.T) {
	t.Parallel()
	r := pageRig(t)
	r.do(claimed(page(7, "risky"), page(8, "next")), evPromptWritten{7}, turnStart(modeBypass))
	check(t, "to the agent", r.takeOps(), "prompt risky  false", "interrupt   false")
	check(t, "reported", prompts(r.send(t)), `prompt.sent {"seq":7}`, `prompt.cancelled {"seq":7,"why":"bypass"}`)
	got := r.shown()
	if !slices.Contains(got, "notice: "+fmt.Sprintf(noticeWebUnasked, r.h.cfg.Agent)) || slices.Contains(got, "notice: "+noticeWebStop) {
		t.Fatalf("shown %q", got)
	}
	r.do(turnEnd(TurnInterrupted))
	check(t, "the next, now in bypass", prompts(r.send(t)), `prompt.cancelled {"seq":8,"why":"web_off"}`)
	check(t, "never written", r.takeOps())

	w := pageRig(t)
	w.do(claimed(page(9, "risky")), turnStart(modeBypass))
	check(t, "to the agent", w.ops(), "prompt risky  false", "interrupt   false")
	check(t, "before the write returned", prompts(w.send(t)))
	w.do(turnEnd(TurnInterrupted), evPromptWritten{9})
	check(t, "once written", prompts(w.send(t)), `prompt.sent {"seq":9}`, `prompt.cancelled {"seq":9,"why":"bypass"}`)
	if w.h.page.current != nil {
		t.Fatalf("kept %+v", w.h.page.current)
	}
}

// passQuiet steps the clock past a page command's quiet wait and hands
// the loop what fired (every wait due, stale ones too).
func (r *hostRig) passQuiet(t *testing.T) {
	t.Helper()
	r.clock.WaitForWaiters(t, 1)
	r.clock.mu.Lock()
	due := 0
	for _, w := range r.clock.waiters {
		if !w.at.After(r.clock.now.Add(commandQuiet)) {
			due++
		}
	}
	r.clock.mu.Unlock()
	r.clock.Advance(commandQuiet)
	for range due {
		select {
		case m := <-r.h.ev:
			r.do(m)
		case <-time.After(10 * time.Second): // a hung test, not a timing
			t.Fatal("a quiet wait fired nothing")
		}
	}
}

// A slash command from the page is tracked until done: sent once written;
// read by the turn it starts, if it starts one (its bypass stop applies
// there too); else read without a turn once the agent was quiet for
// commandQuiet after its write or its last report. The next held prompt
// waits for it.
func TestHostPageCommandIsDone(t *testing.T) {
	t.Parallel()
	r := pageRig(t)
	r.do(claimed(page(4, testModelCmd), page(5, "go")), evPromptWritten{4})
	check(t, "one at a time", r.takeOps(), "prompt "+testModelCmd+"  false")
	r.clock.WaitForWaiters(t, 1)
	r.clock.Advance(commandQuiet / 2)
	r.do(evReport{Report{Kind: ReportOutput, Text: "Set model to opus"}}) // the quiet starts again
	// The write's wait fires early: it waits for the rest.
	r.clock.Advance(commandQuiet / 2)
	r.do(<-r.h.ev)
	check(t, "not quiet yet", r.takeOps())
	r.passQuiet(t)
	check(t, "reported", prompts(r.send(t)), `prompt.sent {"seq":4}`, `prompt.read {"seq":4}`)
	check(t, "the next", r.takeOps(), "prompt go  false")

	c := pageRig(t)
	c.do(claimed(page(6, "/compact")), evPromptWritten{6}, turnStart(testMode), turnEnd(TurnCompleted))
	c.passQuiet(t) // armed at the write: stale once the turn took it
	check(t, "its turn", prompts(c.send(t)), `prompt.sent {"seq":6}`, `prompt.read {"seq":6}`)

	b := pageRig(t)
	b.do(claimed(page(7, "/compact")), evPromptWritten{7}, turnStart(modeBypass))
	check(t, "a command's bypass turn", b.ops(), "prompt /compact  false", "interrupt   false")
	check(t, "cancelled", prompts(b.send(t)), `prompt.sent {"seq":7}`, `prompt.cancelled {"seq":7,"why":"bypass"}`)
}

// A plain page prompt the agent took but started no turn for (a dialog
// swallowed it) never holds the page's next prompts: after the quiet it is
// done, read without a turn, and the next is written. A turn that starts
// in time still takes it.
func TestHostPagePromptNoTurnTookIsDone(t *testing.T) {
	t.Parallel()
	r := pageRig(t)
	r.do(claimed(page(4, testWork), page(5, testAlso)), evPromptWritten{4})
	check(t, "one at a time", r.takeOps(), "prompt work  false")
	r.passQuiet(t)
	check(t, "done without a turn", prompts(r.send(t)), `prompt.sent {"seq":4}`, `prompt.read {"seq":4}`)
	check(t, "the next", r.takeOps(), "prompt also  false")

	c := pageRig(t)
	c.do(claimed(page(6, testWork)), evPromptWritten{6}, turnStart(testMode))
	c.passQuiet(t) // armed at the write: stale once the turn took it
	check(t, "its turn", prompts(c.send(t)), `prompt.sent {"seq":6}`, `prompt.read {"seq":6}`)
	if w := c.h.page.current; w == nil || w.turn != c.h.turnID {
		t.Fatalf("current %+v while its turn runs", w)
	}
}

// A chatty slash command from the page (or an ended input's quiet bound)
// keeps one clock wait, whatever the number of the agent's reports: each
// report only moves the wait's due time, and the wait, when it fires
// early, waits again for the rest.
func TestHostQuietWaitsOnceForManyReports(t *testing.T) {
	t.Parallel()
	r := pageRig(t)
	r.do(claimed(page(4, testCost)), evPromptWritten{4})
	r.clock.Advance(10 * time.Second)
	for range 50 {
		r.do(evReport{Report{Kind: ReportOutput, Text: testCostOut}})
	}
	if n := r.clock.waiting(); n != 1 {
		t.Fatalf("%d clock waits after 50 reports, want 1", n)
	}
	r.clock.Advance(commandQuiet - 10*time.Second) // the write's wait fires early: it waits for the rest
	r.do(<-r.h.ev)
	check(t, "not quiet yet", prompts(r.send(t)), `prompt.sent {"seq":4}`)
	if n := r.clock.waiting(); n != 1 {
		t.Fatalf("%d clock waits after an early fire, want 1", n)
	}
	r.clock.Advance(10 * time.Second)
	r.do(<-r.h.ev)
	check(t, "quiet since the last report", prompts(r.send(t)), `prompt.read {"seq":4}`)

	e := newHostRig(t, true)
	e.do(evInput{wireMsg{Type: msgPrompt, Text: "/context"}}, evInput{wireMsg{Type: msgEndWhenIdle}})
	for range 50 {
		e.do(evReport{Report{Kind: ReportOutput, Text: testCostOut}})
	}
	if n := e.clock.waiting(); n != 1 {
		t.Fatalf("%d clock waits after 50 reports of an ended input, want 1", n)
	}
}

// Forty slash commands from the page that start no turn never lock the
// page out: each is done (read without a turn) in its time, the next
// written after it, and nothing stays held or current. As entire-api
// hands them over: at most 32 claimed and unreported at once (its cap of
// unsent prompts), the rest claimed by a later poll once some are done.
func TestHostManyPageCommandsNeverLockThePageOut(t *testing.T) {
	t.Parallel()
	r := pageRig(t)
	const maxUnsent = 32 // entire-api's cap: waiting and claimed
	var all []livestream.HostPrompt
	for i := range 40 {
		all = append(all, page(int64(i+1), testCost))
	}
	r.do(claimed(all[:maxUnsent]...))
	for i := range 40 {
		if i == len(all)-maxUnsent { // i done: the still claimed and the new, 32
			r.do(claimed(all[i:]...))
		}
		check(t, fmt.Sprintf("command %d", i+1), r.takeOps(), "prompt /cost  false")
		r.do(evPromptWritten{int64(i + 1)})
		r.passQuiet(t)
	}
	reports := prompts(r.send(t))
	if len(reports) != 80 || reports[79] != `prompt.read {"seq":40}` {
		t.Fatalf("%d reports, the last %q", len(reports), reports[len(reports)-1])
	}
	if r.h.page.current != nil || len(r.h.page.held) != 0 {
		t.Fatalf("current %+v, held %d", r.h.page.current, len(r.h.page.held))
	}
}

// A failed write cancels the prompt (write_failed) and never shows it as
// the page's; the prompt reports go out past a full control log, which
// drops the host's other events.
func TestHostPagePromptReportsAreKept(t *testing.T) {
	t.Parallel()
	r := pageRig(t)
	r.h.logFull.Store(true)
	r.do(turnStart(testMode), turnEnd(TurnCompleted))
	r.do(claimed(page(4, "go")))
	r.do(evWriteFailed{agentOp{kind: opPrompt, text: "go", webSeq: 4}, errors.New("broken pipe")})
	sent := r.send(t)
	if slices.ContainsFunc(sent, func(s string) bool { return strings.HasPrefix(s, "turn.") }) {
		t.Fatalf("the full log took a turn event: %q", sent)
	}
	check(t, "reported", prompts(sent), `prompt.cancelled {"seq":4,"why":"write_failed"}`)
	if !slices.Contains(r.shown(), "failure: Not sent to Claude (from the page): go") {
		t.Fatal("the failure wasn't shown")
	}
}

// A prompt cut off by the end (/exit closed the agent's input as its
// write was out) is not reported write_failed: the server's
// session_ended closes it; nor shown, as the page's or as a failure.
func TestHostPagePromptCutOffByTheEnd(t *testing.T) {
	t.Parallel()
	r := pageRig(t)
	r.do(claimed(page(4, "go")), evInput{wireMsg{Type: msgPrompt, Text: testExit}})
	r.do(evWriteFailed{agentOp{kind: opPrompt, text: "go", webSeq: 4}, errors.New("file already closed")})
	check(t, "reported", prompts(r.send(t)))
	for _, l := range r.shownNow() {
		if strings.Contains(l, "go") {
			t.Fatalf("shown %q", l)
		}
	}
	<-r.drv.Done()
}

// A page prompt written (shown as the page's) but cut off by the end
// before any turn took it (/exit typed just after its write) is followed,
// at the end, by a line saying so, as the page says it; one whose turn
// started isn't.
func TestHostPagePromptWrittenThenEndedSaysSo(t *testing.T) {
	t.Parallel()
	r := pageRig(t)
	r.do(claimed(page(4, "go")), evPromptWritten{4}, evInput{wireMsg{Type: msgPrompt, Text: testExit}})
	<-r.drv.Done()
	r.do(evExited{})
	got := r.shown()
	i := slices.Index(got, "page_prompt: go")
	if i < 0 || !slices.Contains(got[i+1:], "notice: "+fmt.Sprintf(noticePageUntaken, r.h.cfg.Agent)) {
		t.Fatalf("shown %q", got)
	}

	ran := pageRig(t)
	ran.do(claimed(page(4, "go")), evPromptWritten{4}, turnStart(testMode), evInput{wireMsg{Type: msgPrompt, Text: testExit}})
	<-ran.drv.Done()
	ran.do(evExited{})
	if got := ran.shown(); slices.Contains(got, "notice: "+fmt.Sprintf(noticePageUntaken, ran.h.cfg.Agent)) {
		t.Fatalf("shown %q", got)
	}
}

// A host that stopped reporting (another host took the session, the
// session is someone else's) writes none of the page's held prompts once
// the turn ends, nor takes the ones a poll in flight brings after; the
// page may not act on it.
func TestHostSilencedWritesNoHeldPagePrompt(t *testing.T) {
	t.Parallel()
	for _, err := range []error{
		&livestream.HostError{StatusCode: 409, Code: livestream.CodeHostSuperseded},
		&livestream.HostError{StatusCode: 409, Code: livestream.CodeAlreadyRunning, Machine: "other"},
		&livestream.HostError{StatusCode: 403, Code: livestream.CodeNotOwner},
	} {
		t.Run(err.Error(), func(t *testing.T) {
			t.Parallel()
			r := pageRig(t)
			r.do(evInput{wireMsg{Type: msgPrompt, Text: testWork}}, turnStart(testMode))
			r.takeOps()
			r.do(claimed(page(6, "held one")), evRefused{testPollCall, err}, turnEnd(TurnCompleted))
			r.do(claimed(page(7, "late one")), turnStart(testMode), turnEnd(TurnCompleted))
			check(t, "to the agent", r.takeOps())
			if c := r.h.control(); c.On {
				t.Fatalf("control on: %+v", c)
			}
			if len(r.h.page.held) != 0 || r.h.page.current != nil {
				t.Fatalf("held %v, current %+v", r.h.page.held, r.h.page.current)
			}
			if slices.ContainsFunc(r.log, func(s string) bool { return strings.Contains(s, "page prompt 7") }) {
				t.Fatalf("the late one was taken: %q", r.log)
			}
		})
	}
}

// A terminal's prompt and a page prompt claimed at idle before its turn
// started don't go to the agent together: the page's waits for the
// terminal's turn to end, then starts its own turn, read by it. A turn
// end with no start (the terminal's prompt started none) lets it go too.
func TestHostPagePromptWaitsForATerminalPromptsTurn(t *testing.T) {
	t.Parallel()
	r := pageRig(t)
	r.do(evInput{wireMsg{Type: msgPrompt, Text: testWork}}, claimed(page(6, "page one")))
	check(t, "at once", r.takeOps(), "prompt work  false")
	r.do(turnStart(testMode))
	terminalTurn := r.h.turnID
	check(t, "in the terminal's turn", r.takeOps())
	check(t, "nothing reported in the terminal's turn", prompts(r.send(t)))
	r.do(turnEnd(TurnCompleted))
	check(t, "after the terminal's turn", r.takeOps(), "prompt page one  false")
	r.do(evPromptWritten{6}, turnStart(testMode))
	if w := r.h.page.current; w == nil || w.turn != r.h.turnID || w.turn == terminalTurn {
		t.Fatalf("current %+v, turn %s, the terminal's %s", w, r.h.turnID, terminalTurn)
	}
	check(t, "its own turn", prompts(r.send(t)), `prompt.sent {"seq":6}`, `prompt.read {"seq":6}`)

	e := pageRig(t)
	e.do(evInput{wireMsg{Type: msgPrompt, Text: testWork}}, claimed(page(7, "page two")))
	check(t, "at once", e.takeOps(), "prompt work  false")
	e.do(turnEnd(TurnCompleted))
	check(t, "after a turn end", e.takeOps(), "prompt page two  false")

	// A terminal's slash command may start no turn, and a failed write
	// starts none: neither holds the page's prompts back.
	c := pageRig(t)
	c.do(evInput{wireMsg{Type: msgPrompt, Text: testCost}}, claimed(page(8, "page three")))
	check(t, "after a terminal's command", c.takeOps(), "prompt /cost  false", "prompt page three  false")
	f := pageRig(t)
	f.do(evInput{wireMsg{Type: msgPrompt, Text: testWork}}, claimed(page(9, "page four")))
	check(t, "at once", f.takeOps(), "prompt work  false")
	f.do(evWriteFailed{agentOp{kind: opPrompt, text: testWork}, errors.New("broken pipe")})
	check(t, "after a failed write", f.takeOps(), "prompt page four  false")
}

// A page prompt whose turn (not in bypass) started before its write
// returned is reported read by that turn, never sent; while the turn runs
// it stays current and the next waits; once that turn is over, the next
// is written.
func TestHostPagePromptReadBeforeItsWriteReturned(t *testing.T) {
	t.Parallel()
	r := pageRig(t)
	r.do(claimed(page(4, "one"), page(5, "two")), turnStart(testMode))
	check(t, "to the agent", r.takeOps(), "prompt one  false")
	r.do(evPromptWritten{4})
	check(t, "read, not sent", prompts(r.send(t)), `prompt.read {"seq":4}`)
	if w := r.h.page.current; w == nil || w.seq != 4 {
		t.Fatalf("current %+v while its turn runs", w)
	}
	check(t, "the next waits", r.takeOps())
	r.do(turnEnd(TurnCompleted))
	check(t, "the next after its turn", r.takeOps(), "prompt two  false")

	o := pageRig(t)
	o.do(claimed(page(8, "one"), page(9, "two")), turnStart(testMode), turnEnd(TurnCompleted))
	check(t, "to the agent", o.takeOps(), "prompt one  false")
	o.do(evPromptWritten{8})
	check(t, "read, not sent", prompts(o.send(t)), `prompt.read {"seq":8}`)
	check(t, "the next once written", o.takeOps(), "prompt two  false")
	if w := o.h.page.current; w == nil || w.seq != 9 {
		t.Fatalf("current %+v", w)
	}
}

// stepQuiet steps the clock by d and hands the loop what fired, if any:
// whether a quiet wait fired.
func (r *hostRig) stepQuiet(t *testing.T, d time.Duration) bool {
	t.Helper()
	before := r.clock.waiting()
	r.clock.Advance(d)
	if r.clock.waiting() == before {
		return false
	}
	select {
	case m := <-r.h.ev:
		r.do(m)
	case <-time.After(10 * time.Second): // a hung test, not a timing
		t.Fatal("a quiet wait fired nothing")
	}
	return true
}

// The page's prompts go to Claude one turn at a time around the turns and
// the quiet: one claimed during a turn waits for its end; one claimed with
// the turn's end waits behind the one held before it; while a slash
// command's quiet runs (30 s, no report since its write) the next waits,
// a nanosecond before the quiet is up too, and goes the moment it is up;
// one claimed while a page prompt's turn runs waits for that turn's end.
// At no point are two prompts out to Claude at once.
func TestHostPagePromptsOneTurnAtATimeAroundTheQuiet(t *testing.T) {
	t.Parallel()
	const quiet = 30 * time.Second // the spec's: an ended input's quiet bound
	r := pageRig(t)
	r.do(evInput{wireMsg{Type: msgPrompt, Text: testWork}}, turnStart(testMode))
	check(t, "the terminal's", r.takeOps(), "prompt work  false")
	r.do(claimed(page(1, testCost)))
	check(t, "during a turn", r.takeOps())
	r.do(turnEnd(TurnCompleted), claimed(page(2, "two")))
	check(t, "at the turn's end: the oldest only", r.takeOps(), "prompt /cost  false")
	r.do(evPromptWritten{1})
	r.do(claimed(page(3, "three")))
	check(t, "during the quiet", r.takeOps())
	if r.stepQuiet(t, quiet-time.Nanosecond) {
		t.Fatal("the quiet was up a nanosecond early")
	}
	check(t, "a nanosecond before the quiet is up", r.takeOps())
	if !r.stepQuiet(t, time.Nanosecond) {
		t.Fatal("the quiet wasn't up at 30 s")
	}
	check(t, "the quiet up", r.takeOps(), "prompt two  false")
	r.do(evPromptWritten{2}, turnStart(testMode), claimed(page(4, "four")))
	check(t, "during the page prompt's turn", r.takeOps())
	r.stepQuiet(t, time.Hour) // a stale quiet wait, if one is left, takes nothing
	check(t, "still during its turn", r.takeOps())
	r.do(turnEnd(TurnCompleted))
	check(t, "after its turn", r.takeOps(), "prompt three  false")
	r.do(evPromptWritten{3}, turnStart(testMode), turnEnd(TurnCompleted))
	check(t, "the last", r.takeOps(), "prompt four  false")
	check(t, "reports", prompts(r.send(t)),
		`prompt.sent {"seq":1}`, `prompt.read {"seq":1}`,
		`prompt.sent {"seq":2}`, `prompt.read {"seq":2}`,
		`prompt.sent {"seq":3}`, `prompt.read {"seq":3}`)
}

// The page's Stop of a prompt, whichever comes first, it or the prompt's
// start: in the same answer as its claim it is never written (stopped);
// sent after the write, before or after its turn started, the turn is
// stopped once, by the page; sent once the prompt is done it stops
// nothing.
func TestHostPageStopOfAPromptAsItStarts(t *testing.T) {
	t.Parallel()
	same := pageRig(t)
	same.do(evCommands{0, true, livestream.HostCommands{Cursor: 1, Claimed: []livestream.HostPrompt{page(5, "go")},
		Commands: []livestream.HostCommand{cmd(1, livestream.CommandStop, `{"prompt_seq":5}`)}}})
	check(t, "stopped in its claim's answer", same.takeOps())
	check(t, "reported", prompts(same.send(t)), `prompt.cancelled {"seq":5,"why":"stopped"}`)

	for _, stopFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("stop before the turn's start %v", stopFirst), func(t *testing.T) {
			t.Parallel()
			r := pageRig(t)
			r.do(claimed(page(6, "go")), evPromptWritten{6})
			check(t, "written", r.takeOps(), "prompt go  false")
			if stopFirst {
				r.do(stopPrompt(1, 6), turnStart(testMode))
			} else {
				r.do(turnStart(testMode), stopPrompt(1, 6))
			}
			check(t, "stopped", r.takeOps(), "interrupt   false")
			r.do(stopPrompt(2, 6)) // the page's Stop again
			check(t, "stopped once", r.takeOps())
			r.do(turnEnd(TurnInterrupted))
			sent := r.send(t)
			check(t, "reports", prompts(sent), `prompt.sent {"seq":6}`, `prompt.read {"seq":6}`)
			if !slices.Contains(sent, `turn.end {"by":"web","reason":"interrupted"}`) {
				t.Fatalf("sent %q", sent)
			}
			r.do(stopPrompt(3, 6)) // done: nothing to stop
			check(t, "after it was done", r.takeOps())
		})
	}
}

// A page prompt whose turn starts in bypass is stopped after the fact:
// Claude reports its mode only with the turn's start, so the interrupt
// goes in that same step, before anything else, the turn ends by the
// page, and the prompt is cancelled (bypass), never read; the terminals
// say why. With the page then watching only, a prompt claimed in bypass
// is cancelled (web_off) and never written.
func TestHostBypassPagePromptStoppedAfterTheFact(t *testing.T) {
	t.Parallel()
	r := pageRig(t)
	r.do(claimed(page(7, "deploy")), evPromptWritten{7})
	check(t, "written", r.takeOps(), "prompt deploy  false")
	r.do(turnStart(modeBypass))
	check(t, "in the turn's own start", r.takeOps(), "interrupt   false")
	r.do(evReport{Report{Kind: ReportOutput, Text: "Running deploy.sh"}}, turnEnd(TurnInterrupted))
	sent := r.send(t)
	check(t, "reports", prompts(sent), `prompt.sent {"seq":7}`, `prompt.cancelled {"seq":7,"why":"bypass"}`)
	if !slices.Contains(sent, `turn.end {"by":"web","reason":"interrupted"}`) {
		t.Fatalf("sent %q", sent)
	}
	if !slices.Contains(r.shown(), "notice: "+fmt.Sprintf(noticeWebUnasked, r.h.cfg.Agent)) {
		t.Fatal("the terminals weren't told")
	}
	r.do(claimed(page(8, "again")))
	check(t, "claimed in bypass", r.takeOps())
	check(t, "cancelled", prompts(r.send(t)), `prompt.cancelled {"seq":8,"why":"web_off"}`)
}

// Known gap (follow-up 154), pinned: page prompts the host holds when it
// stops reporting (goQuiet) are dropped, never written and never
// reported, and those held when the session ends are not reported
// either: entire-api closes them (host_replaced, session_ended) only if
// a new host registers or the final state reaches it; else they stay
// claimed.
func TestHostLeavesDroppedPagePromptsClaimed(t *testing.T) {
	t.Parallel()
	q := pageRig(t)
	q.do(evInput{wireMsg{Type: msgPrompt, Text: testWork}}, turnStart(testMode), claimed(page(6, "six"), page(7, "seven")))
	q.send(t)
	q.do(evRefused{testPollCall, &livestream.HostError{StatusCode: 403, Code: livestream.CodeNotOwner}}, turnEnd(TurnCompleted))
	check(t, "written once silenced", q.takeOps(), "prompt work  false")
	check(t, "reported once silenced", prompts(q.send(t)))
	if len(q.h.page.held) != 0 {
		t.Fatalf("held %v after reporting stopped", q.h.page.held)
	}

	e := pageRig(t)
	e.do(evInput{wireMsg{Type: msgPrompt, Text: testWork}}, turnStart(testMode), claimed(page(8, "eight")))
	e.send(t)
	e.do(evInput{wireMsg{Type: msgPrompt, Text: testExit}})
	<-e.drv.Done()
	e.do(evExited{})
	sent := e.send(t)
	check(t, "reported at the end", prompts(sent))
	if !slices.ContainsFunc(sent, func(s string) bool { return strings.HasPrefix(s, "state ended") }) {
		t.Fatalf("the end's state not sent: %q", sent)
	}
}

// Every command the console refuses is refused however it is typed or
// sent: any case, after leading whitespace or a byte order mark, with
// arguments after a space, a tab or a line break (the terminal's from a
// terminal and the page; the page-only ones from the page, the terminal
// sends them on). /exit, so written, ends the session from either; a
// near miss (/clearx, a command not first, after a zero-width space) is
// no refused command.
func TestHostRefusesTypedCommandsAnyWay(t *testing.T) {
	t.Parallel()
	refuse := map[string]string{testClear: "no", "/reset": "no", "/new": "no"}
	pageBlocked := []string{"/mcp", "/allowed-tools", "/add-dir", "/unknown-cmd"}
	ways := func(c string) []string {
		return []string{c, strings.ToUpper(c), "  " + c, "\t" + c, c + " now", c + "\tnow", c + "\nnow", c + "\r\nnow",
			"\ufeff" + c, "\u00a0" + c + "\u3000x", c + "\u2028x", "\n" + c + "\n"}
	}
	edit := func(c *hostConfig) { c.Refuse, c.PageAllow = refuse, []string{testCompact, testCost, testModel} }
	rig := func(t *testing.T) *hostRig {
		t.Helper()
		r := newHostRigWith(t, true, edit)
		controlOn(r)
		r.do(turnEnd(TurnCompleted))
		r.send(t)
		r.shown()
		return r
	}
	for c := range refuse {
		for _, text := range ways(c) {
			r := rig(t)
			r.do(evInput{wireMsg{Type: msgPrompt, Text: text}}, claimed(page(1, text)))
			if ops := r.ops(); len(ops) != 0 {
				t.Errorf("%q reached the agent: %q", text, ops)
			}
			if got := prompts(r.send(t)); fmt.Sprint(got) != fmt.Sprint([]string{`prompt.cancelled {"seq":1,"why":"refused"}`}) {
				t.Errorf("%q from the page: reported %q", text, got)
			}
		}
	}
	for _, c := range pageBlocked {
		for _, text := range ways(c) {
			r := rig(t)
			r.do(claimed(page(1, text)))
			if ops := r.ops(); len(ops) != 0 {
				t.Errorf("%q from the page reached the agent: %q", text, ops)
			}
		}
	}
	for _, text := range ways(testExit) {
		for _, from := range []string{byTerminal, byPage} {
			r := rig(t)
			if from == byTerminal {
				r.do(evInput{wireMsg{Type: msgPrompt, Text: strings.TrimSpace(text)}}) // the view trims a typed line
			} else {
				r.do(claimed(page(1, text)))
			}
			if !r.h.ending {
				t.Errorf("%q from the %s didn't end the session", text, from)
			}
		}
	}
	// Plain prompts (not starting with "/") go through; unknown slash commands
	// are refused fail-closed from the page.
	for _, text := range []string{"please /clear", "\u200b/clear"} {
		r := rig(t)
		r.do(claimed(page(1, text)))
		if r.h.ending || len(r.ops()) != 1 {
			t.Errorf("%q: ending %v, to the agent %q", text, r.h.ending, r.ops())
		}
	}
	for _, text := range []string{"/clearx", "/exits", "/config-ish"} {
		r := rig(t)
		r.do(claimed(page(1, text)))
		if r.h.ending || len(r.ops()) != 0 {
			t.Errorf("%q: ending %v, to the agent %q (want refused)", text, r.h.ending, r.ops())
		}
	}
}
