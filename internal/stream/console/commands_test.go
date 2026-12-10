package console

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// pollRig runs a poller on a fake clock against scripted answers.
type pollRig struct {
	clock   *fakeClock
	mu      sync.Mutex
	script  []pollAnswer
	asked   []string // "first" or "after=<n>", and " wait=0" for a wait of 0
	got     []livestream.HostCommands
	working []bool // each change told
	refused []error
	logs    []string
	polls   chan struct{}
	done    chan struct{}
}

type pollAnswer struct {
	c   livestream.HostCommands
	err error
}

func runPoller(t *testing.T, script ...pollAnswer) *pollRig {
	t.Helper()
	r := &pollRig{clock: newFakeClock(), script: script, polls: make(chan struct{}, 64), done: make(chan struct{})}
	p := &commandPoller{clock: r.clock, delay: func(n int, _ time.Duration) time.Duration { return time.Duration(n) * time.Second },
		poll: func(ctx context.Context, after int64, hasAfter bool, wait time.Duration) (livestream.HostCommands, error) {
			r.mu.Lock()
			ask := "first"
			if hasAfter {
				ask = fmt.Sprintf("after=%d", after)
			}
			if wait == 0 {
				ask += " wait=0"
			}
			r.asked = append(r.asked, ask)
			if len(r.script) == 0 {
				r.mu.Unlock()
				r.polls <- struct{}{}
				<-ctx.Done() // parked until the test ends
				return livestream.HostCommands{}, ctx.Err()
			}
			a := r.script[0]
			r.script = r.script[1:]
			r.mu.Unlock()
			r.polls <- struct{}{}
			return a.c, a.err
		},
		got:     func(_ int64, _ bool, c livestream.HostCommands) { r.mu.Lock(); r.got = append(r.got, c); r.mu.Unlock() },
		working: func(up bool) { r.mu.Lock(); r.working = append(r.working, up); r.mu.Unlock() },
		refused: func(err error) { r.mu.Lock(); r.refused = append(r.refused, err); r.mu.Unlock() },
		log:     func(s string) { r.mu.Lock(); r.logs = append(r.logs, s); r.mu.Unlock() },
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	go func() { p.run(ctx); close(r.done) }()
	return r
}

func (r *pollRig) asks() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.asked...)
}

func stopCmd(seq int64, body string) livestream.HostCommand {
	return livestream.HostCommand{Seq: seq, Kind: livestream.CommandStop, Body: []byte(body)}
}

// The first poll has no after and asks wait=0 (its 200 turns control on:
// it mustn't park); each next passes the last answer's cursor,
// at once after an answer with commands. An answer without commands back in
// under a second (a drain, a pass that only moved the cursor) waits a
// second first. The first 200 is told once: polling works.
func TestPollerFollowsTheCursor(t *testing.T) {
	t.Parallel()
	r := runPoller(t,
		pollAnswer{c: livestream.HostCommands{Cursor: 1, Commands: []livestream.HostCommand{stopCmd(1, `{"turn_id":"t1"}`)}}},
		pollAnswer{c: livestream.HostCommands{Cursor: 1}}, // empty and early
	)
	<-r.polls
	<-r.polls
	r.clock.WaitForWaiters(t, 1) // the pause
	r.clock.Advance(time.Second)
	<-r.polls // parked on the third
	check(t, "polls", r.asks(), "first wait=0", "after=1", "after=1")
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.got) != 2 || fmt.Sprint(r.working) != "[true]" {
		t.Fatalf("handed %d answers, told working %v", len(r.got), r.working)
	}
}

// A retryable failure waits the stream's delay (growing) and asks wait=0
// next, from the same cursor; a refusal the host keeps reporting through
// (invalid_cursor, host_not_registered, a cell without the repo) is logged
// and polled again from the stored cursor after the delay; a server without
// host/commands/claim (an older replica in a rolling deploy) is polled again too,
// no sooner than unsupportedPause, said once in the log only. The third
// failure in a row, or at once a server without host/commands/claim, tells the
// loop polling stopped working, and the next 200 that it works again. A
// refusal that stops the host's reporting goes to the host and stops the
// poller.
func TestPollerFailures(t *testing.T) {
	t.Parallel()
	netErr := errors.New("connection refused")
	unsupported := fmt.Errorf("poll: %w", livestream.ErrConsoleUnsupported)
	r := runPoller(t,
		pollAnswer{c: livestream.HostCommands{Cursor: 4, Commands: []livestream.HostCommand{stopCmd(4, `{"turn_id":"t1"}`)}}},
		pollAnswer{err: netErr},
		pollAnswer{err: &livestream.HostError{StatusCode: 400, Code: livestream.CodeInvalidCursor}},
		pollAnswer{err: fmt.Errorf("poll: %w: %w", livestream.ErrRepoElsewhere, &livestream.HostError{StatusCode: 404})}, // as hostSend wraps it
		pollAnswer{c: livestream.HostCommands{Cursor: 4}},
		pollAnswer{err: unsupported},
		pollAnswer{err: unsupported},
		pollAnswer{c: livestream.HostCommands{Cursor: 5, Commands: []livestream.HostCommand{stopCmd(5, `{"turn_id":"t2"}`)}}},
	)
	<-r.polls
	<-r.polls
	r.clock.WaitForWaiters(t, 1)
	r.clock.Advance(time.Second) // retry 1
	<-r.polls                    // invalid_cursor
	r.clock.WaitForWaiters(t, 1)
	r.clock.Advance(2 * time.Second)
	<-r.polls // elsewhere
	r.clock.WaitForWaiters(t, 1)
	r.clock.Advance(3 * time.Second)
	<-r.polls // a 200 again
	r.clock.WaitForWaiters(t, 1)
	r.clock.Advance(time.Second) // early and empty
	<-r.polls                    // unsupported
	r.clock.WaitForWaiters(t, 1)
	r.clock.Advance(unsupportedPause - time.Second)
	select {
	case <-r.polls:
		t.Fatal("polled again before unsupportedPause")
	case <-time.After(50 * time.Millisecond):
	}
	r.clock.Advance(time.Second)
	<-r.polls // unsupported again
	r.clock.WaitForWaiters(t, 1)
	r.clock.Advance(unsupportedPause)
	<-r.polls // a 200: works again
	<-r.polls // parked on the next
	check(t, "polls", r.asks(), "first wait=0", "after=4", "after=4 wait=0", "first wait=0", "first wait=0",
		"after=4", "after=4 wait=0", "after=4 wait=0", "after=5")
	r.mu.Lock()
	if len(r.refused) != 0 || len(r.logs) != 3 || len(r.got) != 3 || fmt.Sprint(r.working) != "[true false true false true]" {
		t.Fatalf("refused %v logs %q answers %d working %v", r.refused, r.logs, len(r.got), r.working)
	}
	r.mu.Unlock()

	s := runPoller(t, pollAnswer{err: &livestream.HostError{StatusCode: 409, Code: livestream.CodeHostSuperseded}})
	<-s.polls
	<-s.done
	if len(s.refused) != 1 {
		t.Fatalf("refused %v", s.refused)
	}
}

// One failed poll, or two in a row, leave the page in control (a 503
// passing, a 429, a network blip): only the third failure in a row turns
// it off, however long the waits between them; a 200 starts the count
// again.
func TestPollerControlOffAfterThreeFailuresInARow(t *testing.T) {
	t.Parallel()
	unavailable := &livestream.HostError{StatusCode: 503}
	r := runPoller(t,
		pollAnswer{c: livestream.HostCommands{Cursor: 1}},
		pollAnswer{err: unavailable},
		pollAnswer{c: livestream.HostCommands{Cursor: 1}},
		pollAnswer{err: &livestream.HostError{StatusCode: 429}},
		pollAnswer{err: errors.New("connection reset")},
		pollAnswer{c: livestream.HostCommands{Cursor: 1}},
		pollAnswer{err: unavailable},
		pollAnswer{err: unavailable},
		pollAnswer{err: unavailable},
		pollAnswer{c: livestream.HostCommands{Cursor: 1}},
	)
	working := func() string {
		r.mu.Lock()
		defer r.mu.Unlock()
		return fmt.Sprint(r.working)
	}
	for i := range 10 {
		<-r.polls
		r.clock.WaitForWaiters(t, 1) // the poll's answer handled: its pause
		const on = "[true]"
		want := map[int]string{1: on, 4: on, 7: on, 8: "[true false]"}[i]
		if got := working(); want != "" && got != want {
			t.Fatalf("after poll %d, working %s, want %s", i+1, got, want)
		}
		r.clock.Advance(time.Hour) // each failure's wait, or an early answer's pause
	}
	<-r.polls // parked on the eleventh
	if got := working(); got != "[true false true]" {
		t.Fatalf("working %s, want on, off at the third failure in a row, on again", got)
	}
}

// A refusal that keeps failing the same way is logged once per run: again
// only when its text changes, or after a 200 ended the run.
func TestPollerLogsARunOfFailuresOnce(t *testing.T) {
	t.Parallel()
	invalid := &livestream.HostError{StatusCode: 400, Code: livestream.CodeInvalidCursor}
	r := runPoller(t, pollAnswer{err: invalid}, pollAnswer{err: invalid}, pollAnswer{c: livestream.HostCommands{}}, pollAnswer{err: invalid})
	for range 4 {
		<-r.polls
		r.clock.WaitForWaiters(t, 1)
		r.clock.Advance(time.Minute)
	}
	<-r.polls // parked on the fifth
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.logs) != 2 {
		t.Fatalf("logs %q", r.logs)
	}
}

// Each command is handled once: an answer that repeats it, or a restart
// from the stored cursor that lists it again, hands it over no more; the
// seqs an answered poll's after passed are forgotten.
func TestPageCommandsHandledOnce(t *testing.T) {
	t.Parallel()
	var p pageCommands
	type answer struct {
		after    int64
		hasAfter bool
		seqs     []int64
		want     []int64 // handed to the loop
		kept     int     // seqs remembered after it
	}
	for i, a := range []answer{
		{0, false, []int64{1, 2}, []int64{1, 2}, 2},
		{0, false, []int64{1, 2}, nil, 2},          // a lost answer: the same again
		{2, true, []int64{3}, []int64{3}, 1},       // after=2 passed 1 and 2
		{0, false, []int64{3, 4}, []int64{4}, 2},   // a restart from the stored cursor
		{4, true, nil, nil, 0},                     // empty: everything passed
		{4, true, []int64{6, 5}, []int64{6, 5}, 2}, // in the order listed
	} {
		var cs []livestream.HostCommand
		for _, s := range a.seqs {
			cs = append(cs, livestream.HostCommand{Seq: s, Kind: livestream.CommandEnd})
		}
		var got []int64
		for _, c := range p.fresh(a.after, a.hasAfter, cs) {
			got = append(got, c.Seq)
		}
		if fmt.Sprint(got) != fmt.Sprint(a.want) || len(p.seen) != a.kept {
			t.Fatalf("answer %d: handed %v (want %v), kept %d (want %d)", i, got, a.want, len(p.seen), a.kept)
		}
	}
}

// controlOn reports a mode that asks and a poll that works: the page may
// act.
func controlOn(r *hostRig) {
	r.do(evReport{Report{Kind: ReportTurnStart, PermissionMode: testMode}}, evPolling{true})
}

func cmd(seq int64, kind, body string) livestream.HostCommand {
	return livestream.HostCommand{Seq: seq, Kind: kind, Body: []byte(body)}
}

// The page's Allow answers the open request as the terminal's y would,
// resolved via web; its Stop interrupts the running turn, once, and the
// turn ends by web; a repeated answer does nothing more; its End ends the
// session.
func TestHostTakesThePageCommands(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	controlOn(r)
	r.do(evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: testTool, Summary: "ls"}}})
	turn := r.h.turnID
	page := evCommands{0, false, livestream.HostCommands{Cursor: 2, Commands: []livestream.HostCommand{
		cmd(1, livestream.CommandDecision, `{"request_id":"r1","decision":"allow"}`),
		cmd(2, livestream.CommandStop, `{"turn_id":"`+turn+`"}`),
	}}}
	r.do(page, page)
	check(t, "to the agent", r.ops(), "answer  r1 true", "interrupt   false")
	if sent := r.send(t); !slices.Contains(sent, "resolve r1 allow web") {
		t.Fatalf("sent %q", sent)
	}
	r.do(evReport{Report{Kind: ReportTurnEnd, Reason: TurnInterrupted}})
	if sent := r.send(t); !slices.Contains(sent, `turn.end {"by":"web","reason":"interrupted"}`) {
		t.Fatalf("sent %q", sent)
	}
	shown := r.shown()
	if !slices.Contains(shown, "notice: "+noticeWebAnswered) || !slices.Contains(shown, "notice: "+noticeWebStop) {
		t.Fatalf("shown %q", shown)
	}
	r.do(evCommands{2, true, livestream.HostCommands{Cursor: 3, Commands: []livestream.HostCommand{cmd(3, livestream.CommandEnd, `{}`)}}})
	<-r.drv.Done()
	if got := r.shown(); !slices.Contains(got, "notice: "+noticeWebEnd) {
		t.Fatalf("shown %q", got)
	}
}

// The first answer wins: a page decision for a request the terminal
// answered, a Stop of a turn that isn't the running one, or a second
// interrupt of the same turn, does nothing (the terminal says nothing; the
// status log says why).
func TestHostFirstAnswerWins(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	controlOn(r)
	r.do(evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: testTool, Summary: "ls"}}},
		evInput{wireMsg{Type: msgAnswer, RequestID: "r1", Allow: false}},
		evInput{wireMsg{Type: msgInterrupt}})
	turn := r.h.turnID
	r.do(evCommands{0, false, livestream.HostCommands{Cursor: 3, Commands: []livestream.HostCommand{
		cmd(1, livestream.CommandDecision, `{"request_id":"r1","decision":"allow"}`),
		cmd(2, livestream.CommandStop, `{"turn_id":"`+turn+`"}`),
		cmd(3, livestream.CommandStop, `{"turn_id":"another"}`),
	}}})
	check(t, "to the agent", r.ops(), "answer  r1 false", "interrupt   false")
	r.do(evReport{Report{Kind: ReportTurnEnd, Reason: TurnInterrupted}})
	if sent := r.send(t); !slices.Contains(sent, "resolve r1 deny terminal") || !slices.Contains(sent, `turn.end {"by":"terminal","reason":"interrupted"}`) {
		t.Fatalf("sent %q", sent)
	}
	if len(r.log) < 3 {
		t.Fatalf("status log %q", r.log)
	}
}

// Without control (bypass here) the page's Stop and Allow/Deny are not
// applied, only logged; End still ends the session (it is allowed in
// watch-only). Malformed bodies and unknown kinds are logged and skipped.
func TestHostPageCommandsWithoutControl(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	r.do(evReport{Report{Kind: ReportTurnStart, PermissionMode: modeBypass}}, evPolling{true},
		evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: testTool, Summary: "ls"}}})
	turn := r.h.turnID
	r.do(evCommands{0, false, livestream.HostCommands{Cursor: 5, Commands: []livestream.HostCommand{
		cmd(1, livestream.CommandDecision, `{"request_id":"r1","decision":"allow"}`),
		cmd(2, livestream.CommandStop, `{"turn_id":"`+turn+`"}`),
		cmd(3, livestream.CommandStop, `{"turn_id":`),
		cmd(4, "dance", `{}`),
	}}})
	if ops := r.ops(); len(ops) != 0 {
		t.Fatalf("to the agent: %q", ops)
	}
	if len(r.log) != 4 {
		t.Fatalf("status log %q", r.log)
	}
	r.do(evCommands{5, true, livestream.HostCommands{Cursor: 6, Commands: []livestream.HostCommand{cmd(6, livestream.CommandEnd, `{}`)}}})
	<-r.drv.Done()
}

// A decision the page sent after its Stop of the same turn (queued behind
// it, or in a later answer) is not applied once the turn is stopping: the
// request isn't answered via web but expires with the turn, as the Stop
// asked.
func TestHostPageDecisionAfterItsStop(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	controlOn(r)
	r.do(evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: testTool, Summary: "ls"}}},
		evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r2", Tool: testTool, Summary: "pwd"}}})
	turn := r.h.turnID
	r.do(evCommands{0, false, livestream.HostCommands{Cursor: 2, Commands: []livestream.HostCommand{
		cmd(1, livestream.CommandStop, `{"turn_id":"`+turn+`"}`),
		cmd(2, livestream.CommandDecision, `{"request_id":"r1","decision":"allow"}`),
	}}})
	r.do(evCommands{2, true, livestream.HostCommands{Cursor: 3, Commands: []livestream.HostCommand{
		cmd(3, livestream.CommandDecision, `{"request_id":"r2","decision":"deny"}`),
	}}})
	check(t, "to the agent", r.ops(), "interrupt   false")
	r.do(evReport{Report{Kind: ReportTurnEnd, Reason: TurnInterrupted}})
	sent := r.send(t)
	for _, want := range []string{testR1TurnEnd, "resolve r2 turn_end ", `turn.end {"by":"web","reason":"interrupted"}`} {
		if !slices.Contains(sent, want) {
			t.Fatalf("sent %q, want %q among them", sent, want)
		}
	}
	if shown := r.shown(); slices.Contains(shown, "notice: "+noticeWebAnswered) {
		t.Fatalf("shown %q", shown)
	}
}

// A Stop or Allow/Deny older than commandLate (its age_ms) is not
// applied: entire-api hears command.expired late, through the queue's kept
// path (an outage never drops it), and the terminals say which button
// came too late. One just at the bound is applied; End has no bound.
func TestHostLatePageCommands(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	controlOn(r)
	r.do(evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: testTool, Summary: "ls"}}},
		evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r2", Tool: testTool, Summary: "git status"}}})
	r.send(t)
	r.shown()
	turn := r.h.turnID
	late := func(c livestream.HostCommand, ms int64) livestream.HostCommand { c.AgeMS = ms; return c }
	r.do(evCommands{0, false, livestream.HostCommands{Cursor: 3, Commands: []livestream.HostCommand{
		late(cmd(1, livestream.CommandDecision, `{"request_id":"r1","decision":"allow"}`), 30_001),
		late(cmd(2, livestream.CommandStop, `{"turn_id":"`+turn+`"}`), 95_000),
		late(cmd(3, livestream.CommandDecision, `{"request_id":"r2","decision":"deny"}`), 30_000),
	}}})
	check(t, "to the agent", r.ops(), "answer  r2 false")
	r.h.calls.mu.Lock()
	var kept []string
	for _, c := range r.h.calls.calls {
		if strings.HasPrefix(c.what, livestream.EventCommandExpired) && !c.event {
			kept = append(kept, c.what)
		}
	}
	r.h.calls.mu.Unlock()
	check(t, "kept reports", kept, "command.expired c1.expired", "command.expired c2.expired")
	check(t, "sent", r.send(t), `command.expired {"seq":1,"why":"late"}`, `command.expired {"seq":2,"why":"late"}`,
		"resolve r2 deny web")
	check(t, "shown", r.shown(), "notice: The Allow from the session's page arrived too late, not applied.",
		"notice: The Stop from the session's page arrived too late, not applied.",
		`permission r2 Bash "git status" denied`, "notice: "+noticeWebAnswered)
	if r.h.phase != phaseActive || r.h.perms["r1"] == nil {
		t.Fatalf("phase %s, r1 open %v: a late command was applied", r.h.phase, r.h.perms["r1"] != nil)
	}
	r.do(evCommands{3, true, livestream.HostCommands{Cursor: 4, Commands: []livestream.HostCommand{late(cmd(4, livestream.CommandEnd, `{}`), 600_000)}}})
	<-r.drv.Done()
}

// An early answer with claimed prompts is not empty: the next poll goes at
// once.
func TestPollerClaimedIsNotEmpty(t *testing.T) {
	t.Parallel()
	r := runPoller(t, pollAnswer{c: livestream.HostCommands{Cursor: 0, Claimed: []livestream.HostPrompt{{Seq: 1, Text: "hi"}}}})
	<-r.polls
	select { // before the change the poller pauses a second on the fake clock: this times out
	case <-r.polls: // parked on the second, with no pause between
	case <-time.After(5 * time.Second):
		t.Fatal("the poller paused after an answer with a claimed prompt")
	}
	check(t, "polls", r.asks(), "first wait=0", "after=0")
}

// A claimed prompt is taken once: every answer lists it until the host
// reported it, and the host keeps a plain set of the seqs it took (no
// pruning: one entry per page prompt for the session's life).
func TestPageCommandsTakesEachPromptOnce(t *testing.T) {
	t.Parallel()
	var p pageCommands
	for i, a := range []struct {
		claimed []int64
		want    []int64
		kept    int
	}{
		{[]int64{5}, []int64{5}, 1},
		{[]int64{5, 6}, []int64{6}, 2}, // 5 not reported yet: listed again
		{[]int64{6}, nil, 2},           // 5 reported: no longer listed, still kept
		{nil, nil, 2},
		{[]int64{8, 7}, []int64{8, 7}, 4},
		{[]int64{5, 8}, nil, 4}, // a seq taken once is never taken again
	} {
		var claimed []livestream.HostPrompt
		for _, s := range a.claimed {
			claimed = append(claimed, livestream.HostPrompt{Seq: s, Text: "x"})
		}
		var got []int64
		for _, c := range p.take(claimed) {
			got = append(got, c.Seq)
		}
		if fmt.Sprint(got) != fmt.Sprint(a.want) || len(p.taken) != a.kept {
			t.Fatalf("answer %d: taken %v (want %v), kept %d (want %d)", i, got, a.want, len(p.taken), a.kept)
		}
	}
}

// count is how many of got are want.
func count(got []string, want string) int {
	n := 0
	for _, s := range got {
		if s == want {
			n++
		}
	}
	return n
}

// In acceptEdits and auto, where Claude still asks before what its rules
// don't allow, the page's Allow/Deny reaches Claude once: the first answer
// wins, whichever came first (the page's or the terminal's), the other
// answers nothing (the terminal is told; the page's is logged, and the
// page sees the terminal's resolve). A page answer to a request that
// expired with its turn is not delivered: the request stays expired.
func TestHostPageAnswersOnceInAcceptEditsAndAuto(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{testAcceptEdits, testAuto} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			r := newHostRig(t, true)
			r.do(evReport{Report{Kind: ReportTurnStart, PermissionMode: mode}}, evPolling{true})
			if !r.h.control().On {
				t.Fatalf("control %+v in %s", r.h.control(), mode)
			}
			ask := func(id string) {
				r.do(evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: id, Tool: testTool, Summary: "rm -r build"}}})
			}
			decide := func(seq int64, id, decision string) evCommands {
				return evCommands{seq - 1, true, livestream.HostCommands{Cursor: seq, Commands: []livestream.HostCommand{
					cmd(seq, livestream.CommandDecision, `{"request_id":"`+id+`","decision":"`+decision+`"}`)}}}
			}
			ask("r1")
			ask("r2")
			r.send(t)
			r.shown()
			// The page first, then the terminal's y.
			r.do(decide(1, "r1", decisionDeny), evInput{wireMsg{Type: msgAnswer, RequestID: "r1", Allow: true}})
			// The terminal first, then the page's Allow.
			r.do(evInput{wireMsg{Type: msgAnswer, RequestID: "r2", Allow: false}}, decide(2, "r2", decisionAllow))
			check(t, "to the agent", r.takeAnswers(), "answer  r1 false", "answer  r2 false")
			sent := r.send(t)
			check(t, "resolves", resolves(sent), "resolve r1 deny web", "resolve r2 deny terminal")
			shown := r.shown()
			if count(shown, "notice: "+noticeWebAnswered) != 1 || count(shown, "notice: "+noticeAnswered) != 1 {
				t.Fatalf("shown %q: want the page's answer said once and the terminal's late y told once", shown)
			}
			if !slices.ContainsFunc(r.log, func(s string) bool { return strings.Contains(s, "request r2 was already answered") }) {
				t.Fatalf("the page's late answer not logged: %q", r.log)
			}
			// A request that expired with its turn: the page's Allow finds
			// nothing to answer.
			ask("r3")
			r.do(evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}}, decide(3, "r3", decisionAllow))
			check(t, "after r3 expired", r.takeAnswers())
			check(t, "r3's resolves", resolves(r.send(t)), "resolve r3 turn_end ")
		})
	}
}

// takeAnswers is takeOps' answers.
func (r *hostRig) takeAnswers() []string {
	return slices.DeleteFunc(r.takeOps(), func(s string) bool { return !strings.HasPrefix(s, opAnswer) })
}

// resolves are the permission resolves among sent, in order.
func resolves(sent []string) []string {
	return slices.DeleteFunc(slices.Clone(sent), func(s string) bool { return !strings.HasPrefix(s, "resolve ") })
}

// The page's Stop and the turn's end race: whichever the loop sees first,
// the turn ends once (one turn.end), at most one interrupt goes to Claude,
// a Stop that comes after the turn ended stops nothing (no interrupt, no
// "(interrupted)"), and a turn that finished on its own though the Stop
// was sent ends completed, not by the page. The next turn can be stopped
// again.
func TestHostPageStopRacingTheTurnsEnd(t *testing.T) {
	t.Parallel()
	stop := func(seq int64, turn string) evCommands {
		return evCommands{seq - 1, true, livestream.HostCommands{Cursor: seq, Commands: []livestream.HostCommand{
			cmd(seq, livestream.CommandStop, `{"turn_id":"`+turn+`"}`)}}}
	}
	turnEnds := func(sent []string) []string {
		return slices.DeleteFunc(slices.Clone(sent), func(s string) bool { return !strings.HasPrefix(s, "turn.end ") })
	}

	// The turn's end first.
	r := newHostRig(t, true)
	controlOn(r)
	turn := r.h.turnID
	r.send(t)
	r.shown()
	r.do(evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}}, stop(1, turn))
	check(t, "to the agent", r.ops())
	check(t, "turn ends", turnEnds(r.send(t)), `turn.end {"reason":"completed"}`)
	if shown := r.shown(); slices.Contains(shown, "notice: "+noticeWebStop) || slices.Contains(shown, "notice: "+noticeInterrupted) {
		t.Fatalf("shown %q", shown)
	}

	// The Stop first; the turn finished on its own before the interrupt
	// landed; the same Stop again, then a Stop of the next turn.
	s := newHostRig(t, true)
	controlOn(s)
	turn = s.h.turnID
	s.send(t)
	s.do(stop(1, turn), evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}}, stop(2, turn))
	check(t, "to the agent", s.takeOps(), "interrupt   false")
	check(t, "turn ends", turnEnds(s.send(t)), `turn.end {"reason":"completed"}`)
	s.do(evReport{Report{Kind: ReportTurnStart, PermissionMode: testMode}})
	s.do(stop(3, s.h.turnID), stop(4, s.h.turnID), evReport{Report{Kind: ReportTurnEnd, Reason: TurnInterrupted}})
	check(t, "the next turn stopped once", s.takeOps(), "interrupt   false")
	check(t, "its end", turnEnds(s.send(t)), `turn.end {"by":"web","reason":"interrupted"}`)
}

// The age bound of the page's Stop and Allow/Deny is age_ms against
// commandLate: at the bound and under it applied, a millisecond over it not
// (command.expired late, said). It is the server's age alone: the host's
// clock (an hour on since the poll, the machine asleep) plays no part.
// End has no bound.
func TestHostLatePageCommandsAtTheBound(t *testing.T) {
	t.Parallel()
	bound := commandLate.Milliseconds()
	for _, tc := range []struct {
		kind, decision string
		age            int64
		applied        bool
	}{
		{livestream.CommandStop, "", bound - 1, true},
		{livestream.CommandStop, "", bound, true},
		{livestream.CommandStop, "", bound + 1, false},
		{livestream.CommandDecision, decisionAllow, bound, true},
		{livestream.CommandDecision, decisionAllow, bound + 1, false},
		{livestream.CommandDecision, decisionDeny, bound, true},
		{livestream.CommandDecision, decisionDeny, bound + 1, false},
		{livestream.CommandEnd, "", 100 * bound, true},
	} {
		t.Run(fmt.Sprintf("%s %s %d", tc.kind, tc.decision, tc.age), func(t *testing.T) {
			t.Parallel()
			r := newHostRig(t, true)
			controlOn(r)
			r.do(evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: testTool, Summary: "ls"}}})
			r.send(t)
			r.shown()
			r.clock.Advance(time.Hour) // the host's own clock moves on: no matter
			body := map[string]string{
				livestream.CommandStop:     `{"turn_id":"` + r.h.turnID + `"}`,
				livestream.CommandDecision: `{"request_id":"r1","decision":"` + tc.decision + `"}`,
				livestream.CommandEnd:      `{}`,
			}[tc.kind]
			c := cmd(1, tc.kind, body)
			c.AgeMS = tc.age
			r.do(evCommands{0, false, livestream.HostCommands{Cursor: 1, Commands: []livestream.HostCommand{c}}})
			sent := r.send(t)
			expired := slices.Contains(sent, `command.expired {"seq":1,"why":"late"}`)
			var acted bool
			switch tc.kind {
			case livestream.CommandStop:
				acted = slices.Contains(r.ops(), "interrupt   false")
			case livestream.CommandDecision:
				acted = slices.Contains(sent, "resolve r1 "+tc.decision+" web")
			case livestream.CommandEnd:
				<-r.drv.Done()
				acted = true
			}
			if acted != tc.applied || expired == tc.applied {
				t.Fatalf("applied %v, reported expired %v; want applied %v (sent %q)", acted, expired, tc.applied, sent)
			}
		})
	}
}

// A host that stopped reporting (another host took the session over)
// takes no page command a poll in flight brought after, and the page may
// no longer act: control is off, and the terminals never hear that the
// page can control the session, even when a turn's mode would have let it.
func TestHostSilencedTakesNoPageCommand(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	r.do(evPolling{true}) // a poll works; no turn reported a mode yet
	r.do(evRefused{testPollCall, &livestream.HostError{StatusCode: 409, Code: livestream.CodeHostSuperseded}})
	r.do(evReport{Report{Kind: ReportTurnStart, PermissionMode: testMode}},
		evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: testTool, Summary: "ls"}}})
	r.do(evCommands{0, false, livestream.HostCommands{Cursor: 2, Commands: []livestream.HostCommand{
		cmd(1, livestream.CommandDecision, `{"request_id":"r1","decision":"allow"}`),
		cmd(2, livestream.CommandStop, `{"turn_id":"`+r.h.turnID+`"}`),
	}}})
	check(t, "to the agent", r.ops())
	if c := r.h.control(); c.On {
		t.Fatalf("control on after reporting stopped: %+v", c)
	}
	if shown := r.shown(); slices.Contains(shown, "notice: "+noticeWebControl) {
		t.Fatalf("told the page can control a silenced host: %q", shown)
	}
}

// A poll canceled in flight (the session ends, the host stops reporting)
// stops the poller: an answer the poll brought anyway, racing the cancel,
// is not handed to the loop, nothing is polled again, and its goroutine
// returns.
func TestPollerTakesNoAnswerAfterItsCancel(t *testing.T) {
	t.Parallel()
	inFlight := make(chan struct{})
	var mu sync.Mutex
	polls, got := 0, 0
	p := &commandPoller{clock: newFakeClock(), delay: func(int, time.Duration) time.Duration { return time.Second },
		poll: func(ctx context.Context, _ int64, _ bool, _ time.Duration) (livestream.HostCommands, error) {
			mu.Lock()
			polls++
			first := polls == 1
			mu.Unlock()
			if !first {
				return livestream.HostCommands{}, ctx.Err() // polled again after the cancel
			}
			close(inFlight)
			<-ctx.Done()
			return livestream.HostCommands{Cursor: 1, Commands: []livestream.HostCommand{stopCmd(1, `{"turn_id":"t1"}`)}}, nil
		},
		got:     func(int64, bool, livestream.HostCommands) { mu.Lock(); got++; mu.Unlock() },
		working: func(bool) {},
		refused: func(error) {},
		log:     func(string) {},
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { p.run(ctx); close(done) }()
	<-inFlight
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second): // a hung test, not a timing
		t.Fatal("the poller didn't return once canceled")
	}
	mu.Lock()
	defer mu.Unlock()
	if got != 0 || polls != 1 {
		t.Fatalf("%d answers handed, %d polls: want none handed after the cancel, one poll", got, polls)
	}
}
