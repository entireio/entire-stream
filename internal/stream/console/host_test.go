package console

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// The tests' host id and machine.
const (
	testHostID    = "01JF0000000000000000000000"
	testMachine   = "mbp"
	testOther     = "mini" // another machine
	testAgentName = "claude-code"
	testExit      = "/exit"
	testClear     = "/clear"
	testRegister  = "register" // the fake API's register calls
	testMode      = "default"
	testOddMode   = "dontAsk" // a mode the page doesn't act in
	testTool      = "Bash"
)

// fakeDriver records what the host writes to the agent.
type fakeDriver struct {
	mu      sync.Mutex
	done    chan struct{}
	exit    Exit
	ended   bool
	prompts chan string // each prompt written, when set
}

// controlNotSupported is host/state's control while the page can't act.
const controlNotSupported = `{"on":false,"reason":"not_supported"}`

func newFakeDriver() *fakeDriver { return &fakeDriver{done: make(chan struct{})} }

func (d *fakeDriver) Start(func(Report)) error { return nil }

func (d *fakeDriver) Prompt(text string) error {
	if d.prompts != nil {
		d.prompts <- text
	}
	return nil
}

func (d *fakeDriver) Interrupt() error { return nil }

func (d *fakeDriver) Answer(Answer) error { return nil }

func (d *fakeDriver) Done() <-chan struct{} { return d.done }

func (d *fakeDriver) Exit() Exit { d.mu.Lock(); defer d.mu.Unlock(); return d.exit }

func (d *fakeDriver) End(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.ended {
		d.ended = true
		close(d.done)
	}
	return nil
}

// fakeAPI records the host's calls, one line each, and answers from err.
type fakeAPI struct {
	mu    sync.Mutex
	calls []string
	raw   []string         // the JSON of every registration, state and permission open sent
	err   map[string]error // by call kind: register, heartbeat, state, events, open, resolve
}

func (a *fakeAPI) record(kind, line string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls = append(a.calls, line)
	return a.err[kind]
}

func (a *fakeAPI) RegisterHost(_ context.Context, _ string, r livestream.HostRegister) (livestream.HostRegistration, error) {
	a.keep(r)
	return livestream.HostRegistration{HostID: r.HostID}, a.record(testRegister, "register "+r.Machine)
}

func (a *fakeAPI) Heartbeat(context.Context, string, string) error {
	return a.record("heartbeat", "heartbeat")
}

func (a *fakeAPI) PostHostState(_ context.Context, _ string, s livestream.HostState) error {
	a.keep(s)
	turn := "-"
	if s.TurnID != nil {
		turn = "turn"
	}
	return a.record("state", fmt.Sprintf("state %s %s mode=%s terminals=%d", s.Phase, turn, s.PermissionMode, s.TerminalsAttached))
}

func (a *fakeAPI) PostHostEvents(_ context.Context, _, _ string, evs []livestream.HostEvent) ([]int64, error) {
	var body map[string]any
	_ = json.Unmarshal(evs[0].Body, &body) //nolint:errcheck // the host's own JSON
	delete(body, "turn_id")                // a fresh ULID
	data, _ := json.Marshal(body)          //nolint:errcheck,errchkjson // as above
	return []int64{1}, a.record("events", evs[0].Kind+" "+string(data))
}

func (a *fakeAPI) OpenPermission(_ context.Context, _, _, id string, o livestream.PermissionOpen) (string, error) {
	a.keep(o)
	return "pending", a.record("open", fmt.Sprintf("open %s %s %q redacted=%v", id, o.Tool, o.Summary, o.SummaryRedacted))
}

func (a *fakeAPI) ResolvePermission(_ context.Context, _, _, id string, r livestream.PermissionResolve) (string, error) {
	return "", a.record("resolve", fmt.Sprintf("resolve %s %s%s %s", id, r.Decision, r.Expired, r.Via))
}

func (a *fakeAPI) PollCommands(ctx context.Context, _, _ string, _ int64, _ bool, _ time.Duration) (livestream.HostCommands, error) {
	<-ctx.Done() // the rig never registers through evRegistered: no poller runs against this
	return livestream.HostCommands{}, ctx.Err()
}

// keep records v's JSON, whole, for tests of what leaves the machine.
func (a *fakeAPI) keep(v any) {
	data, _ := json.Marshal(v) //nolint:errcheck,errchkjson // the host's own types
	a.mu.Lock()
	a.raw = append(a.raw, string(data))
	a.mu.Unlock()
}

// hostRig is a host whose loop the test drives by hand: it handles events
// and sends the queued calls itself, in order (no goroutines).
type hostRig struct {
	h     *host
	api   *fakeAPI
	drv   *fakeDriver
	clock *fakeClock
	log   []string
	mark  int64 // the test's own terminal's bookmark
}

func newHostRig(t *testing.T, registered bool) *hostRig { return newHostRigWith(t, registered, nil) }

// newHostRigWith is newHostRig with edit's changes to the host's config.
func newHostRigWith(t *testing.T, registered bool, edit func(*hostConfig)) *hostRig {
	t.Helper()
	r := &hostRig{api: &fakeAPI{err: map[string]error{}}, drv: newFakeDriver(), clock: newFakeClock()}
	cfg := hostConfig{Names: claudeNames, AgentName: testAgentName, SessionID: testSession,
		HostID: testHostID, Machine: testMachine, Driver: r.drv, API: r.api, Clock: r.clock,
		Delay: func(int, time.Duration) time.Duration { return time.Second }, Registered: registered,
		Refuse: map[string]string{testClear: "/clear isn't available in the console yet: exit and start a new console."},
		Log:    func(s string) { r.log = append(r.log, s) }}
	if edit != nil {
		edit(&cfg)
	}
	r.h = newHost(t.Context(), cfg)
	if !registered {
		r.h.queueRegister()
	}
	_, r.mark, _ = r.h.msgs.read(fresh, nil)
	return r
}

// do handles events as the loop does, then the state flush.
func (r *hostRig) do(evs ...any) {
	for _, e := range evs {
		r.h.handle(e)
		r.h.flushState()
	}
}

// send sends every queued call in order, once, and returns the API's
// record of them; a failure is classified as the queue would.
func (r *hostRig) send(t *testing.T) []string {
	t.Helper()
	q := r.h.calls
	for {
		q.mu.Lock()
		if len(q.calls) == 0 {
			q.mu.Unlock()
			break
		}
		c := q.calls[0]
		q.calls = q.calls[1:]
		q.mu.Unlock()
		if err := c.call(t.Context()); err != nil && !q.retry(err) {
			q.refused(c.what, err)
		}
	}
	r.api.mu.Lock()
	defer r.api.mu.Unlock()
	out := r.api.calls
	r.api.calls = nil
	return out
}

// shown is what a terminal attached from the start was shown since the
// last call, one string each.
func (r *hostRig) shown() []string { return r.shownUntil(nil) }

// shownNow is shown without waiting: nil when nothing was shown since.
func (r *hostRig) shownNow() []string {
	done := make(chan struct{})
	close(done)
	return r.shownUntil(done)
}

func (r *hostRig) shownUntil(done chan struct{}) []string {
	out, mark, _ := r.h.msgs.read(r.mark, done)
	r.mark = mark
	var s []string
	for _, m := range out {
		switch {
		case m.Line != nil:
			s = append(s, m.Line.Kind+": "+m.Line.Text+strings.TrimSuffix(" ("+m.Line.Fix+")", " ()"))
		case m.Permission != nil:
			s = append(s, fmt.Sprintf("permission %s %s %q %s", m.Permission.RequestID, m.Permission.Tool, m.Permission.Summary, m.Permission.Outcome))
		case m.Status != nil:
			s = append(s, fmt.Sprintf("status %s %s %s", m.Status.Phase, m.Status.Mode, m.Status.Agent))
		}
	}
	return s
}

func (r *hostRig) ops() []string {
	r.h.toAgent.mu.Lock()
	defer r.h.toAgent.mu.Unlock()
	var s []string
	for _, op := range r.h.toAgent.items {
		s = append(s, fmt.Sprintf("%s %s %s %v", op.kind, op.text, op.answer.RequestID, op.answer.Allow))
	}
	return s
}

func check(t *testing.T, what string, got []string, want ...string) {
	t.Helper()
	if fmt.Sprintf("%q", got) != fmt.Sprintf("%q", want) {
		t.Fatalf("%s:\n got %q\nwant %q", what, got, want)
	}
}

// Ctrl-C stops the running turn once; with no turn it says so. The
// terminals show each interrupted turn's end, once, and no other turn's.
func TestHostInterrupt(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	r.do(evInput{wireMsg{Type: msgInterrupt}},
		evReport{Report{Kind: ReportTurnStart}},
		evInput{wireMsg{Type: msgInterrupt}},
		evInput{wireMsg{Type: msgInterrupt}},
		evReport{Report{Kind: ReportTurnEnd, Reason: TurnInterrupted}})
	check(t, "to the agent", r.ops(), "interrupt   false")
	sent := r.send(t)
	if last := sent[len(sent)-2]; last != `turn.end {"by":"terminal","reason":"interrupted"}` {
		t.Fatalf("turn end %s", last)
	}
	got := r.shown()
	interrupted := 0
	for _, s := range got {
		if s == "notice: (interrupted)" {
			interrupted++
		}
	}
	if got[0] != "notice: "+noticeNothingToStop || interrupted != 1 {
		t.Fatalf("shown %q", got)
	}
	r.do(evReport{Report{Kind: ReportTurnStart}}, evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}},
		evReport{Report{Kind: ReportTurnEnd, Reason: TurnInterrupted}}) // no turn runs: no line
	if got := r.shown(); slices.Contains(got, "notice: (interrupted)") {
		t.Fatalf("shown %q", got)
	}
}

// /clear is refused with its line, in any case, and never reaches the
// agent; /exit, in any case, ends the session through the driver.
func TestHostClearRefusedExitEnds(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	r.do(evInput{wireMsg{Type: msgPrompt, Text: "/CLEAR now"}}, evInput{wireMsg{Type: msgPrompt, Text: "/Exit"}})
	if ops := r.ops(); len(ops) != 0 {
		t.Fatalf("to the agent: %q", ops)
	}
	<-r.drv.Done() // End ran
	r.do(evExited{})
	if !r.h.finished || r.h.exitCode != 0 {
		t.Fatalf("finished %v, exit %d", r.h.finished, r.h.exitCode)
	}
	if got := r.shown(); got[0] != "notice: /clear isn't available in the console yet: exit and start a new console." {
		t.Fatalf("shown %q", got)
	}
}

// A host another took over stops reporting: what waited is dropped,
// nothing more is queued, the terminals say why and how to reattach, once
// (the poller's and a queued call's refusals after the heartbeat's say
// nothing more), and the agent goes on.
func TestHostSupersededStopsReporting(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	r.do(evReport{Report{Kind: ReportTurnStart}})
	superseded := &livestream.HostError{StatusCode: 409, Code: livestream.CodeHostSuperseded}
	r.do(evRefused{"heartbeat", superseded}, evRefused{testPollCall, superseded}, evRefused{"permission r1", superseded})
	r.do(evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}})
	if sent := r.send(t); len(sent) != 0 {
		t.Fatalf("reported after being replaced: %q", sent)
	}
	got := r.shown()
	want := "failure: A newer host took this session over: Claude keeps running here, but Entire no longer shows it. " +
		"(Reattach to the newer host with `entire stream claude:" + testSession + " --console` on the machine it runs on)"
	n := 0
	for _, l := range got {
		if strings.HasPrefix(l, "failure: A newer host") {
			n++
		}
	}
	if !contains(got, want) || n != 1 {
		t.Fatalf("shown %q", got)
	}
}

// A refusal for good after the host registered: it stops reporting and
// the terminals say plainly why, naming no account and quoting no server
// text.
func TestHostRefusedForGood(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		err  *livestream.HostError
		want string
	}{
		{"someone else's session", &livestream.HostError{StatusCode: 403, Code: livestream.CodeNotOwner, Message: "not yours"},
			"failure: Signed in to Entire as a different account: run `entire login` as yourself."},
		{"no push access", &livestream.HostError{StatusCode: 403, Message: "forbidden"},
			"notice: Entire refused this session's host: your account can't push to this repo; ask its owner for push access. Claude keeps running here, but Entire no longer shows it."},
		{"the session is gone", &livestream.HostError{StatusCode: 404, Code: livestream.CodeNoLiveSession, Message: "no such session"},
			"notice: Entire no longer has this session: Claude keeps running here, but Entire no longer shows it. For a session Entire shows, /exit and start a new one with `entire stream claude --console`."},
	} {
		r := newHostRig(t, true)
		r.do(evRefused{"state", tc.err})
		if !r.h.quiet {
			t.Errorf("%s: still reporting", tc.name)
		}
		if got := r.shown(); !contains(got, tc.want) {
			t.Errorf("%s: shown %q\nwant %q", tc.name, got, tc.want)
		}
	}
}

// The login stops working mid-session: the terminals tell an expired
// login from none at all.
func TestHostTellsNoLoginFromExpired(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	r.do(evLogin{expired: true}, evLogin{expired: false}, evLogin{expired: true, noLogin: true})
	got := r.shown()
	for _, want := range []string{"failure: login expired: run `entire login`", "notice: Entire login works again.",
		"failure: not logged in to Entire: run `entire login`"} {
		if !contains(got, want) {
			t.Fatalf("shown %q, want %q", got, want)
		}
	}
}

// A host registers first; until the session opens, no_live_session is
// retried quietly, and once registered it is the session gone.
func TestHostRegistersFirst(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, false)
	noSession := &livestream.HostError{StatusCode: 404, Code: livestream.CodeNoLiveSession}
	r.api.err[testRegister] = noSession
	r.do(evReport{Report{Kind: ReportTurnStart}})
	q := r.h.calls
	if c := q.calls[0]; c.what != testRegister || c.call(t.Context()) == nil || !q.retry(noSession) {
		t.Fatalf("first call %s: not retried quietly", c.what)
	}
	r.api.err[testRegister] = nil
	if err := q.calls[0].call(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !r.h.registered.Load() || q.retry(noSession) {
		t.Fatal("registered: a missing session is still retried")
	}
	if m := <-r.h.ev; m != (evRegistered{}) {
		t.Fatalf("loop got %#v", m)
	}
}

// The loop with its goroutines: a prompt reaches the agent through its
// writer, entire-api gets the turn through the queue, /exit ends the agent
// and the loop returns its exit status.
func TestHostRunsTheSession(t *testing.T) {
	t.Parallel()
	api, drv := &fakeAPI{err: map[string]error{}}, newFakeDriver()
	drv.prompts = make(chan string, 1)
	h := newHost(t.Context(), hostConfig{Names: claudeNames, AgentName: testAgentName, SessionID: testSession,
		HostID: testHostID, Machine: testMachine, Driver: drv, API: api, Clock: realClock{},
		Delay: func(int, time.Duration) time.Duration { return time.Second }, Registered: true})
	h.start(t.Context())
	exit := make(chan int, 1)
	go func() { exit <- h.run() }()
	h.post(evInput{wireMsg{Type: msgPrompt, Text: "hello"}})
	if got := <-drv.prompts; got != "hello" {
		t.Fatalf("prompt %q", got)
	}
	h.onReport(Report{Kind: ReportTurnStart, PermissionMode: testMode})
	h.onReport(Report{Kind: ReportTurnEnd, Reason: TurnCompleted})
	h.post(evInput{wireMsg{Type: msgPrompt, Text: testExit}})
	if code := <-exit; code != 0 {
		t.Fatalf("exit %d", code)
	}
	if !h.calls.drain(10 * time.Second) {
		t.Fatal("the last calls did not go out")
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	if got := strings.Join(api.calls, "\n"); !strings.Contains(got, "turn.end") || !strings.HasSuffix(got, "state ended - mode=default terminals=0") {
		t.Fatalf("to entire-api:\n%s", got)
	}
}

// A register retried on the queue's goroutine while the loop takes the
// agent's reports: nothing the loop writes is read there (run with -race).
func TestHostRegistersWhileTurnsReport(t *testing.T) {
	t.Parallel()
	api, drv := &fakeAPI{err: map[string]error{testRegister: &livestream.HostError{StatusCode: 503}}}, newFakeDriver()
	clock := newFakeClock()
	h := newHost(t.Context(), hostConfig{Names: claudeNames, AgentName: testAgentName, SessionID: testSession,
		HostID: testHostID, Machine: testMachine, Driver: drv, API: api, Clock: clock,
		Delay: func(int, time.Duration) time.Duration { return time.Second }})
	h.start(t.Context()) // registers first: the session isn't marked registered
	exit := make(chan int, 1)
	go func() { exit <- h.run() }()
	for i := range 20 {
		h.onReport(Report{Kind: ReportTurnStart, Version: fmt.Sprintf("2.1.%d", i), Model: "opus"})
		h.onReport(Report{Kind: ReportTurnEnd, Reason: TurnCompleted})
		clock.Advance(time.Second) // the register's retries
	}
	h.post(evInput{wireMsg{Type: msgPrompt, Text: testExit}})
	<-exit
}

// A claude that crashed while /exit was handled keeps its exit status: the
// terminals hear the code and entire-api gets claude_exited.
func TestHostCrashDuringExit(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	r.drv.exit = Exit{Code: 3, LastLine: "boom"}
	_ = r.drv.End(t.Context()) //nolint:errcheck // the fake
	r.do(evInput{wireMsg{Type: msgPrompt, Text: testExit}})
	if !r.h.finished || r.h.exitCode != 3 || r.h.msgs.lastMsg().Code != 3 {
		t.Fatalf("finished %v, exit %d, ended %+v", r.h.finished, r.h.exitCode, r.h.msgs.lastMsg())
	}
	if sent := strings.Join(r.send(t), "\n"); !strings.Contains(sent, `failure {"kind":"claude_exited"`) {
		t.Fatalf("to entire-api:\n%s", sent)
	}
}

// A failed Ctrl-C write doesn't leave the turn unstoppable.
func TestHostFailedInterruptCanBeRepeated(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	r.do(evReport{Report{Kind: ReportTurnStart}}, evInput{wireMsg{Type: msgInterrupt}},
		evWriteFailed{agentOp{kind: opInterrupt}, errors.New("broken pipe")},
		evInput{wireMsg{Type: msgInterrupt}})
	check(t, "to the agent", r.ops(), "interrupt   false", "interrupt   false")
}

// A registration accepted after the host stopped reporting starts no heartbeat.
func TestHostQuietStartsNoHeartbeat(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	r.do(evRefused{"heartbeat", &livestream.HostError{StatusCode: 409, Code: livestream.CodeHostSuperseded}}, evRegistered{})
	if r.h.stopBeat != nil {
		t.Fatal("a heartbeat started after the host went quiet")
	}
}

// A registration accepted after the session began to end starts neither
// the heartbeat nor the poller.
func TestHostEndingStartsNoHeartbeat(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	r.do(evInput{wireMsg{Type: msgPrompt, Text: testExit}}, evRegistered{})
	if r.h.stopBeat != nil || r.h.stopPoll != nil {
		t.Fatal("a heartbeat or poller started while the session ends")
	}
	<-r.drv.Done()
}

// A terminal's ended input ends the session once it is idle: after the
// turn its last prompt starts (sent, not yet started, then running, a
// permission open in it), once an open request is answered, at once when
// nothing runs.
func TestHostEndsWhenIdle(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	p := Permission{RequestID: "r1", Tool: testTool, Summary: "ls"}
	for _, step := range []any{
		evInput{wireMsg{Type: msgPrompt, Text: "x"}},
		evInput{wireMsg{Type: msgEndWhenIdle}}, // x's turn is still to start
		evReport{Report{Kind: ReportTurnStart}},
		evReport{Report{Kind: ReportPermission, Permission: p}},
		evInput{wireMsg{Type: msgAnswer, RequestID: "r1", Allow: true}},
	} {
		if r.do(step); r.h.ending {
			t.Fatalf("ending after %#v", step)
		}
	}
	r.do(evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}})
	if !r.h.ending {
		t.Fatal("idle, but not ending")
	}
	<-r.drv.Done() // End ran

	asked := newHostRig(t, true) // a request open outside a turn (a background task's)
	asked.do(evReport{Report{Kind: ReportPermission, Permission: p}}, evInput{wireMsg{Type: msgEndWhenIdle}})
	if asked.h.ending {
		t.Fatal("ending with a request open")
	}
	asked.do(evInput{wireMsg{Type: msgAnswer, RequestID: "r1", Allow: false}})
	if !asked.h.ending {
		t.Fatal("the request answered, but not ending")
	}
	<-asked.drv.Done()

	idle := newHostRig(t, true)
	idle.do(evInput{wireMsg{Type: msgEndWhenIdle}})
	if !idle.h.ending {
		t.Fatal("nothing runs, but not ending at once")
	}
	<-idle.drv.Done()
}

// quietUntilEnd advances r's clock past the quiet bound once n waits are
// armed, and takes the host's events until it ends.
func quietUntilEnd(t *testing.T, r *hostRig, n int) {
	t.Helper()
	r.clock.WaitForWaiters(t, n)
	r.clock.Advance(endQuietBound)
	for !r.h.ending {
		r.do(<-r.h.ev)
	}
	<-r.drv.Done()
}

// Prompts that start fewer turns than sent (Claude merged two into one, or
// a local command started none) don't hold the end for ever: once the
// agent was quiet for the bound, the session ends, saying why.
func TestHostEndsWhenIdleAfterQuiet(t *testing.T) {
	t.Parallel()
	merged := newHostRig(t, true)
	merged.do(evInput{wireMsg{Type: msgPrompt, Text: "a"}}, evInput{wireMsg{Type: msgPrompt, Text: "b"}},
		evInput{wireMsg{Type: msgEndWhenIdle}}, evReport{Report{Kind: ReportTurnStart}},
		evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}})
	if merged.h.ending {
		t.Fatal("ending as the turn ended, before the quiet bound")
	}
	quietUntilEnd(t, merged, 1) // armed once Claude reported since the prompts
	if got := merged.shown(); !contains(got, "notice: "+fmt.Sprintf(noticeQuietEnd, "Claude", endQuietBound)) {
		t.Fatalf("shown %q", got)
	}

	local := newHostRig(t, true)
	local.do(evInput{wireMsg{Type: msgPrompt, Text: "/context"}}, evInput{wireMsg{Type: msgEndWhenIdle}},
		evReport{Report{Kind: ReportOutput, Text: testCostOut}})
	if local.h.ending {
		t.Fatal("ending before the quiet bound")
	}
	quietUntilEnd(t, local, 1)
}

// The quiet bound counts from Claude's first report after the last prompt:
// a slow start (MCP servers, a long resume) reports nothing for a while and
// isn't quiet, and a prompt sent after the bound was armed (or fired) starts
// it again.
func TestHostEndsWhenIdleNotBeforeClaudeReports(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	r.do(evInput{wireMsg{Type: msgPrompt, Text: "do X"}}, evInput{wireMsg{Type: msgEndWhenIdle}})
	r.clock.Advance(2 * endQuietBound)
	if r.h.ending || len(r.h.ev) != 0 {
		t.Fatalf("ending %v, %d events, before Claude reported anything", r.h.ending, len(r.h.ev))
	}
	r.do(evReport{Report{Kind: ReportTurnStart}}, evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}})
	if !r.h.ending {
		t.Fatal("the prompt's turn ended, but not ending")
	}
	<-r.drv.Done()

	late := newHostRig(t, true) // two prompts, one turn: the bound armed, then another terminal's prompt
	late.do(evInput{wireMsg{Type: msgPrompt, Text: "a"}}, evInput{wireMsg{Type: msgPrompt, Text: "b"}},
		evInput{wireMsg{Type: msgEndWhenIdle}}, evReport{Report{Kind: ReportTurnStart}},
		evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}})
	late.clock.WaitForWaiters(t, 1)
	late.clock.Advance(endQuietBound)
	late.do(evInput{wireMsg{Type: msgPrompt, Text: "c"}}, <-late.h.ev) // c before the bound's event
	if late.h.ending {
		t.Fatal("a prompt sent as the bound passed was cut")
	}
}

// A prompt sent mid-turn that Claude runs as a turn of its own, after the
// first, holds the end until that turn ended.
func TestHostEndsWhenIdleAfterAMidTurnPrompt(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	for _, step := range []any{
		evInput{wireMsg{Type: msgPrompt, Text: "a"}},
		evInput{wireMsg{Type: msgEndWhenIdle}},
		evReport{Report{Kind: ReportTurnStart}},
		evInput{wireMsg{Type: msgPrompt, Text: "b"}}, // mid-turn
		evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}},
		evReport{Report{Kind: ReportTurnStart}}, // b's own turn
	} {
		if r.do(step); r.h.ending {
			t.Fatalf("ending after %#v", step)
		}
	}
	r.do(evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}})
	if !r.h.ending {
		t.Fatal("b's turn ended, but not ending")
	}
	<-r.drv.Done()
}

// A long outage: the host's events past the queue's bound are dropped
// (the open permission is kept), and once entire-api takes a call again
// the terminals and the log are told how many, once.
func TestHostTellsTheEventsDroppedInAnOutage(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	r.do(evReport{Report{Kind: ReportTurnStart}},
		evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: testTool, Summary: "ls"}}})
	for range maxQueuedEvents / 2 {
		r.do(evTerminals{1}, evTerminals{-1}) // an event each, entire-api unreachable: nothing goes out
	}
	r.shown()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { r.h.calls.run(ctx); close(done) }() // entire-api is back
	defer func() { cancel(); <-done }()
	if !r.h.calls.drain(time.Minute) {
		t.Fatal("not drained")
	}
	r.do(<-r.h.ev)
	select {
	case m := <-r.h.ev:
		t.Fatalf("told again: %#v", m)
	default:
	}
	sent := r.send(t)
	if len(sent) != maxQueuedEvents+2 || sent[0] != "open r1 "+testTool+` "ls" redacted=false` || sent[1] != "terminal.attached {}" {
		t.Fatalf("sent %d calls, starting %q", len(sent), sent[:3])
	}
	check(t, "shown", r.shown(), "notice: Entire couldn't take this session's activity for a long while: 1 of its oldest events (turns, terminals, failures) were dropped; its page misses them.")
	if !contains(r.log, "console: 1 control events dropped while entire-api didn't take them") {
		t.Fatalf("log %q", r.log)
	}
}

// With the session's control log full, the events dropped in an outage
// are logged but not told: the terminals already heard the log is full.
func TestHostTellsNoDropsOnceTheLogIsFull(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	for range maxQueuedEvents/2 + 1 {
		r.do(evTerminals{1}, evTerminals{-1})
	}
	r.h.logFull.Store(true)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { r.h.calls.run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	if !r.h.calls.drain(time.Minute) {
		t.Fatal("not drained")
	}
	select {
	case m := <-r.h.ev:
		t.Fatalf("told %#v", m)
	default:
	}
	if !contains(r.log, "console: 2 control events dropped while entire-api didn't take them") {
		t.Fatalf("log %q", r.log)
	}
}

// lastControl is the control of the last state (or registration) the fake
// API kept.
func (a *fakeAPI) lastControl(t *testing.T) string {
	t.Helper()
	a.mu.Lock()
	defer a.mu.Unlock()
	for i := len(a.raw) - 1; i >= 0; i-- {
		var v struct {
			Control *livestream.HostControl `json:"control"`
		}
		if json.Unmarshal([]byte(a.raw[i]), &v) == nil && v.Control != nil {
			data, _ := json.Marshal(v.Control) //nolint:errcheck,errchkjson // the host's own type
			return string(data)
		}
	}
	t.Fatal("no control sent")
	return ""
}

// The host registers as not_supported (no poll has worked yet) and stays
// so whatever the mode, bypass included (the page's End would reach
// nothing), until a poll has a 200; then each turn's mode sets the control
// it reports (a mode that asks on, bypass watch-only), mid-session too.
// Once polling stops working (an older replica answering without
// host/commands/claim) control is not_supported again, and on at the next 200.
// The terminals hear that the page can control the session once, the first
// time control is on.
func TestHostReportsWebControl(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, false)
	want := func(what, ctl string) {
		t.Helper()
		r.send(t)
		if got := r.api.lastControl(t); got != ctl {
			t.Fatalf("%s: %s, want %s", what, got, ctl)
		}
	}
	notSupported := controlNotSupported
	want("registration", notSupported)
	r.do(evReport{Report{Kind: ReportTurnStart, PermissionMode: modeBypass}})
	want("bypass before a poll worked", notSupported)
	r.do(evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}}, evReport{Report{Kind: ReportTurnStart, PermissionMode: testMode}})
	want("default before a poll worked", notSupported)
	if shown := r.shown(); slices.Contains(shown, "notice: "+noticeWebControl) {
		t.Fatalf("control said before a poll worked: %q", shown)
	}
	r.do(evPolling{true})
	want("the first 200", `{"on":true}`)
	r.do(evPolling{false})
	want("polling stopped working", notSupported)
	r.do(evPolling{true})
	want("a 200 again", `{"on":true}`)
	r.do(evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}}, evReport{Report{Kind: ReportTurnStart, PermissionMode: modeBypass}})
	want("bypass mid-session", `{"on":false,"reason":"bypass"}`)
	n := 0
	for _, l := range r.shown() {
		if l == "notice: "+noticeWebControl {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("the page's control said %d times, want once", n)
	}
}

// The terminals say the page can control the session only once it can:
// polling works and the mode lets the page act. A poll's 200 before any
// turn reported a mode, or in bypass or a mode the page doesn't act in,
// says nothing (the page can only End there); the first turn in a mode the
// page acts in says it, once.
func TestHostSaysWebControlOnlyWhenOn(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, false)
	n := 0
	said := func() int { // all told so far (shown reads on from its last read)
		for _, l := range r.shown() {
			if l == "notice: "+noticeWebControl {
				n++
			}
		}
		return n
	}
	r.do(evPolling{true})
	if n := said(); n != 0 {
		t.Fatalf("said %d times while waiting for the mode", n)
	}
	r.do(evReport{Report{Kind: ReportTurnStart, PermissionMode: modeBypass}})
	r.do(evPolling{false}, evPolling{true})
	if n := said(); n != 0 {
		t.Fatalf("said %d times in bypass", n)
	}
	r.do(evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}}, evReport{Report{Kind: ReportTurnStart, PermissionMode: testOddMode}})
	if n := said(); n != 0 {
		t.Fatalf("said %d times in an unknown mode", n)
	}
	r.do(evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}}, evReport{Report{Kind: ReportTurnStart, PermissionMode: testMode}})
	if n := said(); n != 1 {
		t.Fatalf("said %d times once control was on, want once", n)
	}
	r.do(evPolling{false}, evPolling{true}, evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}},
		evReport{Report{Kind: ReportTurnStart, PermissionMode: modeBypass}}, evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}},
		evReport{Report{Kind: ReportTurnStart, PermissionMode: testMode}})
	if n := said(); n != 1 {
		t.Fatalf("said %d times, want once", n)
	}
}

// Ending the session stops the poller at once: nothing the page sends is
// taken while the agent ends.
func TestHostEndStopsThePoller(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	stopped := false
	r.h.stopPoll = func() { stopped = true }
	r.do(evPolling{working: true}, evReport{Report{Kind: ReportTurnStart, PermissionMode: testMode}})
	r.send(t)
	r.do(evInput{wireMsg{Type: msgPrompt, Text: testExit}})
	if !stopped {
		t.Fatal("the poller still runs while the session ends")
	}
	// The page can't act once the poller stopped: nothing it sends now
	// would be taken.
	r.send(t)
	if got, want := r.api.lastControl(t), controlNotSupported; got != want {
		t.Fatalf("control while ending: %s, want %s", got, want)
	}
	// A poller's report already queued when it was stopped turns nothing
	// back on.
	r.do(evPolling{working: true})
	r.send(t)
	if got, want := r.api.lastControl(t), controlNotSupported; got != want {
		t.Fatalf("control after a late poller report: %s, want %s", got, want)
	}
	<-r.drv.Done()
}

// The terminal's commands read as the page's do: /exit with words after
// it, or /clear after a tab, is the command.
func TestHostTypedCommandsAnyWhitespace(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	r.do(evInput{wireMsg{Type: msgPrompt, Text: "/clear\tnow"}})
	if ops := r.ops(); len(ops) != 0 {
		t.Fatalf("to the agent: %q", ops)
	}
	r.do(evInput{wireMsg{Type: msgPrompt, Text: "/exit please"}})
	<-r.drv.Done()
}
