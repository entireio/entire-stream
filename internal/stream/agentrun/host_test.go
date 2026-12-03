//nolint:goconst // test prompts and values
package agentrun

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// fakeDriver records what the host asks of the agent; emit plays reports.
type fakeDriver struct {
	mu         sync.Mutex
	on         func(Report)
	prompts    []string
	answers    []Answer
	interrupts int
	starts     int
	done       chan struct{}
	exit       AgentExit
	startErr   error
	onStart    func()     // runs as the agent starts
	endExit    *AgentExit // the agent's exit when End ends it (a crash during the end)
	// blockPrompts: a prompt's write blocks until the agent ends (an
	// agent that stopped reading its input), then fails.
	blockPrompts bool
}

func newFakeDriver() *fakeDriver { return &fakeDriver{done: make(chan struct{})} }

func (d *fakeDriver) Start(_ context.Context, _ string, _ bool, on func(Report)) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.startErr != nil {
		return d.startErr
	}
	if d.onStart != nil {
		d.onStart()
	}
	d.on, d.starts = on, d.starts+1
	select {
	case <-d.done: // a restart: a new run
		d.done = make(chan struct{})
	default:
	}
	return nil
}
func (d *fakeDriver) Prompt(text string) error {
	d.mu.Lock()
	if d.blockPrompts {
		done := d.done
		d.mu.Unlock()
		<-done
		return errors.New("write |1: file already closed")
	}
	defer d.mu.Unlock()
	select {
	case <-d.done:
		return errors.New("write |1: broken pipe") // the agent exited
	default:
	}
	d.prompts = append(d.prompts, text)
	return nil
}
func (d *fakeDriver) Interrupt() error { d.mu.Lock(); d.interrupts++; d.mu.Unlock(); return nil }
func (d *fakeDriver) Answer(a Answer) error {
	d.mu.Lock()
	d.answers = append(d.answers, a)
	d.mu.Unlock()
	return nil
}
func (d *fakeDriver) End(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	select {
	case <-d.done:
	default:
		if d.endExit != nil {
			d.exit = *d.endExit
		}
		close(d.done)
	}
	return nil
}
func (d *fakeDriver) Done() <-chan struct{} { d.mu.Lock(); defer d.mu.Unlock(); return d.done }
func (d *fakeDriver) Exit() AgentExit       { d.mu.Lock(); defer d.mu.Unlock(); return d.exit }

// crash makes the agent exit by itself with x.
func (d *fakeDriver) crash(x AgentExit) {
	d.mu.Lock()
	d.exit = x
	d.mu.Unlock()
	if err := d.End(context.Background()); err != nil {
		panic(err)
	}
}

func (d *fakeDriver) startCount() int { d.mu.Lock(); defer d.mu.Unlock(); return d.starts }
func (d *fakeDriver) emit(r Report)   { d.mu.Lock(); on := d.on; d.mu.Unlock(); on(r) }
func (d *fakeDriver) got() (prompts []string, answers []Answer, interrupts int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.prompts), slices.Clone(d.answers), d.interrupts
}

// testTerm is a terminal on the host's in-memory connection.
type testTerm struct {
	conn net.Conn
	mu   sync.Mutex
	msgs []wireMsg
}

func (tt *testTerm) send(t *testing.T, m wireMsg) {
	t.Helper()
	if err := json.NewEncoder(tt.conn).Encode(m); err != nil {
		t.Fatal(err)
	}
}

func (tt *testTerm) wait(t *testing.T, what string, ok func(wireMsg) bool) wireMsg {
	t.Helper()
	var found wireMsg
	streamtest.WaitFor(t, what, func() bool {
		tt.mu.Lock()
		defer tt.mu.Unlock()
		for _, m := range tt.msgs {
			if ok(m) {
				found = m
				return true
			}
		}
		return false
	})
	return found
}

type hostRig struct {
	h       *host
	console *streamtest.Console
	driver  *fakeDriver
	term    *testTerm
	done    chan error
}

// startHost runs a host for consoleID with one terminal attached; opts
// change the host before it runs.
func startHost(t *testing.T, opts ...func(*host)) *hostRig {
	t.Helper()
	dir := streamtest.Checkout(t)
	console, api := streamtest.NewConsole(t, streamtest.ConsoleOptions{})
	return startHostOn(t, dir, console, api, opts...)
}

// keeping makes a host's message list keep n entries.
func keeping(n int) func(*host) { return func(h *host) { h.msgs = newMsgList(n) } }

// newTerm attaches a terminal to h that records what it is sent.
func newTerm(h *host) *testTerm {
	a, b := net.Pipe()
	term := &testTerm{conn: b}
	go func() {
		dec := json.NewDecoder(bufio.NewReader(b))
		for {
			var m wireMsg
			if dec.Decode(&m) != nil {
				return
			}
			term.mu.Lock()
			term.msgs = append(term.msgs, m)
			term.msgs = append(term.msgs, m.Lines...) // a state's permissions count as shown
			term.mu.Unlock()
		}
	}()
	h.attach(a)
	return term
}

// startHostOn runs startHost's host on checkout dir and console.
func startHostOn(t *testing.T, dir string, console *streamtest.Console, api string, opts ...func(*host)) *hostRig {
	t.Helper()
	streamtest.LiveEnv(t, dir, "", api, t.TempDir())
	project, err := ResolveCheckout(t.Context(), ".")
	if err != nil {
		t.Fatal(err)
	}
	d := newFakeDriver()
	client := livestream.NewClient(livestream.Config{Credentials: newCredentials(Options{}, project.Repo), MinBackoff: time.Millisecond, MaxBackoff: 20 * time.Millisecond})
	t.Cleanup(client.Close)
	h := newHost(t.Context(), ConsoleConfig{Project: project, Status: NewStatus(io.Discard, "Claude", "claude", ""),
		Agent: "Claude", Product: "Claude Code", Program: "claude", AgentName: "claude-code", SessionID: consoleID, Driver: d, Machine: "devbox", Failures: testFailures,
		Refuse: map[string]string{"/clear": testRefusal}}, client)
	for _, o := range opts {
		o(h)
	}
	if err := h.connect(); err != nil {
		t.Fatal(err)
	}
	if err := d.Start(t.Context(), consoleID, false, h.onReport); err != nil {
		t.Fatal(err)
	}
	term := newTerm(h)
	r := &hostRig{h: h, console: console, driver: d, term: term, done: make(chan error, 1)}
	go func() { r.done <- h.run() }()
	t.Cleanup(func() {
		if err := d.End(context.Background()); err != nil {
			t.Error(err)
		}
		select {
		case err := <-r.done:
			if err != nil {
				t.Errorf("the host: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("the host did not end")
		}
	})
	return r
}

// syncPrompt is the terminal prompt syncTerm and syncWeb write.
const syncPrompt = "sync"

// syncTerm returns once the host's loop handled every terminal message
// sent before: it handles them in order, and a prompt is observable.
func (r *hostRig) syncTerm(t *testing.T) {
	t.Helper()
	p, _, _ := r.driver.got()
	before := len(p)
	r.term.send(t, wireMsg{Type: msgPrompt, Text: syncPrompt})
	streamtest.WaitFor(t, "the loop to catch up", func() bool { p, _, _ := r.driver.got(); return len(p) > before })
}

// syncWeb returns once the host's loop handled every web command pushed
// before: the channel is reconnected the server's way (its earlier frames
// read first, in order), then the terminal is synced.
func (r *hostRig) syncWeb(t *testing.T) {
	t.Helper()
	n := r.console.Connects(consoleID)
	r.console.Reconnect(consoleID)
	streamtest.WaitFor(t, "the reconnect", func() bool { return r.console.Connects(consoleID) > n })
	r.syncTerm(t)
}

func TestHostPromptsFromTerminalAndWeb(t *testing.T) {
	r := startHost(t)
	r.term.send(t, wireMsg{Type: msgPrompt, Text: "fix the flaky test"})
	streamtest.WaitFor(t, "the terminal prompt", func() bool { p, _, _ := r.driver.got(); return len(p) == 1 })
	seq := r.console.WebPrompt(consoleID, "also run the linter")
	streamtest.WaitFor(t, "the web prompt", func() bool { p, _, _ := r.driver.got(); return len(p) == 2 })
	prompts, _, _ := r.driver.got()
	if !slices.Equal(prompts, []string{"fix the flaky test", "also run the linter"}) {
		t.Fatalf("prompts %q", prompts)
	}
	if !slices.Equal(r.console.Acks(), []int64{seq}) {
		t.Fatalf("acks %v, want [%d]", r.console.Acks(), seq)
	}
	r.term.wait(t, "the web prompt shown", func(m wireMsg) bool {
		return m.Line != nil && m.Line.Kind == "prompt" && m.Line.Via == "web" && m.Line.Text == "also run the linter"
	})
	// The turn takes both in: prompt.read for each at its start, the web
	// one with its seq.
	r.driver.emit(Report{Kind: ReportTurnStart, Version: "2.1.333"})
	r.driver.emit(Report{Kind: ReportTurnEnd, Reason: TurnCompleted})
	streamtest.WaitFor(t, "the control events", func() bool { return len(r.console.HostEvents(consoleID)) >= 6 })
	want := []string{"terminal.attached", "prompt.sent", "turn.start", "prompt.read", "prompt.read", "turn.end"}
	if got := r.console.HostEvents(consoleID); !slices.Equal(got, want) {
		t.Fatalf("events %v, want %v", got, want)
	}
	// The terminal's prompt.sent is the host's, the web one's the server's
	// (on ack); neither carries the text.
	var sent []string
	for _, b := range r.console.EventBodies(consoleID, "prompt.sent") {
		sent = append(sent, string(b))
	}
	slices.Sort(sent)
	if want := []string{fmt.Sprintf(`{"seq":%d,"via":"web"}`, seq), `{"via":"terminal"}`}; !slices.Equal(sent, want) {
		t.Fatalf("prompt.sent %q, want %q", sent, want)
	}
	var read []string
	for _, b := range r.console.EventBodies(consoleID, "prompt.read") {
		read = append(read, string(b))
	}
	if want := []string{`{}`, fmt.Sprintf(`{"seq":%d}`, seq)}; !slices.Equal(read, want) {
		t.Fatalf("prompt.read %q, want %q", read, want)
	}
}

// A prompt sent while a turn runs is written at once, not queued, and
// says Claude reads it after the current step.
func TestHostMidTurnPromptWrittenAtOnce(t *testing.T) {
	r := startHost(t)
	r.driver.emit(Report{Kind: ReportTurnStart})
	r.term.send(t, wireMsg{Type: msgPrompt, Text: "also say BANANA"})
	streamtest.WaitFor(t, "the mid-turn prompt written", func() bool { p, _, _ := r.driver.got(); return len(p) == 1 })
	r.term.wait(t, "its note", func(m wireMsg) bool {
		return m.Line != nil && m.Line.Text == "also say BANANA" && m.Line.Note == "sent · Claude reads it after the current step"
	})
}

// testRefusal is the tests' agent's answer to /clear (Refuse).
const testRefusal = "/clear isn't available here"

// A command the agent's command refuses (/clear), from the terminal or the
// web, is answered with its line; the agent never gets it, and the web's
// is still acked (nothing left to redeliver).
func TestHostRefusesACommand(t *testing.T) {
	r := startHost(t)
	streamtest.WaitFor(t, "the channel", func() bool { return r.console.Connected(consoleID) })
	r.term.send(t, wireMsg{Type: msgPrompt, Text: "/clear"})
	seq := r.console.WebPrompt(consoleID, "/clear")
	streamtest.WaitFor(t, "the web /clear acked", func() bool { return slices.Equal(r.console.Acks(), []int64{seq}) })
	r.syncWeb(t)
	streamtest.WaitFor(t, "both refused", func() bool {
		r.term.mu.Lock()
		defer r.term.mu.Unlock()
		n := 0
		for _, m := range r.term.msgs {
			if m.Line != nil && m.Line.Kind == lineNotice && m.Line.Text == testRefusal {
				n++
			}
		}
		return n == 2
	})
	if p, _, _ := r.driver.got(); !slices.Equal(p, []string{syncPrompt}) {
		t.Fatalf("prompts %q: /clear must not reach the agent", p)
	}
}

// A reconnect replays the snapshot; nothing already written is written
// again.
func TestHostNoPromptTwiceAcrossReconnect(t *testing.T) {
	r := startHost(t)
	r.console.WebPrompt(consoleID, "one")
	streamtest.WaitFor(t, "one", func() bool { p, _, _ := r.driver.got(); return len(p) == 1 })
	r.console.Drop(consoleID)
	streamtest.WaitFor(t, "the reconnect", func() bool { return r.console.Connects(consoleID) == 2 && r.console.Connected(consoleID) })
	r.console.WebPrompt(consoleID, "two")
	// A snapshot's prompt written again would come before "two": the
	// deliverer takes them in order.
	streamtest.WaitFor(t, "two", func() bool { p, _, _ := r.driver.got(); return slices.Contains(p, "two") })
	if p, _, _ := r.driver.got(); !slices.Equal(p, []string{"one", "two"}) {
		t.Fatalf("prompts %q", p)
	}
}

// A web interrupt for the running turn interrupts; a stale one doesn't.
// turn.end says who interrupted.
func TestHostWebInterrupt(t *testing.T) {
	r := startHost(t)
	r.driver.emit(Report{Kind: ReportTurnStart})
	turn := r.term.wait(t, "the turn", func(m wireMsg) bool { return m.Turn != nil && m.Turn.Active }).Turn.ID
	r.console.WebInterrupt(consoleID, "01STALE")
	r.console.WebInterrupt(consoleID, turn)
	streamtest.WaitFor(t, "the interrupt", func() bool { _, _, n := r.driver.got(); return n == 1 })
	r.driver.emit(Report{Kind: ReportTurnEnd, Reason: TurnInterrupted})
	streamtest.WaitFor(t, "turn.end", func() bool { return r.console.EventBody(consoleID, "turn.end") != nil })
	var end struct {
		TurnID string `json:"turnId"`
		Reason string `json:"reason"`
		By     string `json:"by"`
	}
	if err := json.Unmarshal(r.console.EventBody(consoleID, "turn.end"), &end); err != nil {
		t.Fatal(err)
	}
	if b := string(r.console.EventBody(consoleID, "interrupt.requested")); !strings.Contains(b, `"via":"web"`) {
		t.Fatalf("interrupt.requested %s", b)
	}
	if end.TurnID != turn || end.Reason != "interrupted" || end.By != "web" {
		t.Fatalf("turn.end %+v", end)
	}
	if _, _, n := r.driver.got(); n != 1 {
		t.Fatalf("%d interrupts, want 1 (the stale one ignored)", n)
	}
	r.term.wait(t, "the notice", func(m wireMsg) bool { return m.Line != nil && m.Line.Text == "Interrupted from the web" })
}

func permissionReport(id string) Report {
	return Report{Kind: ReportPermission, Permission: Permission{RequestID: id, Tool: "Bash", Summary: "git push", Subagent: "Explore: find the race"}}
}

// Terminal first: the host allows; the web's later deny changes nothing;
// the API gets the host's outcome, via terminal.
func TestHostPermissionTerminalFirstWins(t *testing.T) {
	r := startHost(t)
	r.driver.emit(Report{Kind: ReportTurnStart})
	r.driver.emit(permissionReport("req-1"))
	card := r.term.wait(t, "the card", func(m wireMsg) bool { return m.Permission != nil && m.Permission.Outcome == "" }).Permission
	if card.Summary != "git push" || card.Subagent != "Explore: find the race" || !card.Web {
		t.Fatalf("card %+v", card)
	}
	streamtest.WaitFor(t, "the open", func() bool { return len(r.console.Opened(consoleID)) == 1 })
	r.term.send(t, wireMsg{Type: msgAnswer, RequestID: "req-1", Allow: true})
	streamtest.WaitFor(t, "the answer", func() bool { _, a, _ := r.driver.got(); return len(a) == 1 })
	r.console.WebAnswer(consoleID, "req-1", "deny", "no")
	r.syncWeb(t)
	_, answers, _ := r.driver.got()
	if len(answers) != 1 || !answers[0].Allow {
		t.Fatalf("answers %+v, want one allow", answers)
	}
	streamtest.WaitFor(t, "the resolve", func() bool { return len(r.console.Resolutions(consoleID)) == 1 })
	if got := r.console.Resolutions(consoleID); got[0] != "req-1 allowed terminal" {
		t.Fatalf("resolutions %v", got)
	}
	r.term.wait(t, "the outcome", func(m wireMsg) bool { return m.Permission != nil && m.Permission.Outcome == "Allowed in terminal" })
}

// Web first: the host applies the web's deny; the terminal's later allow
// changes nothing; the terminal shows "Denied on web".
func TestHostPermissionWebFirstWins(t *testing.T) {
	r := startHost(t)
	r.driver.emit(Report{Kind: ReportTurnStart})
	r.driver.emit(permissionReport("req-2"))
	streamtest.WaitFor(t, "the open", func() bool { return len(r.console.Opened(consoleID)) == 1 })
	r.console.WebAnswer(consoleID, "req-2", "deny", "not now")
	streamtest.WaitFor(t, "the answer", func() bool { _, a, _ := r.driver.got(); return len(a) == 1 })
	r.term.send(t, wireMsg{Type: msgAnswer, RequestID: "req-2", Allow: true})
	r.syncTerm(t)
	_, answers, _ := r.driver.got()
	if len(answers) != 1 || answers[0].Allow || answers[0].Reason != "not now" {
		t.Fatalf("answers %+v, want one deny with the web's reason", answers)
	}
	streamtest.WaitFor(t, "the resolve", func() bool { return len(r.console.Resolutions(consoleID)) == 1 })
	if got := r.console.Resolutions(consoleID); got[0] != "req-2 denied web" {
		t.Fatalf("resolutions %v", got)
	}
	r.term.wait(t, "the outcome", func(m wireMsg) bool { return m.Permission != nil && m.Permission.Outcome == "Denied on web" })
}

// The turn ends before an answer: the request expires, at the API and in
// the terminal, and a late answer is ignored.
func TestHostPermissionExpiresAtTurnEnd(t *testing.T) {
	r := startHost(t)
	r.driver.emit(Report{Kind: ReportTurnStart})
	r.driver.emit(permissionReport("req-3"))
	r.driver.emit(Report{Kind: ReportTurnEnd, Reason: TurnInterrupted})
	streamtest.WaitFor(t, "the expiry", func() bool { return len(r.console.Resolutions(consoleID)) == 1 })
	if got := r.console.Resolutions(consoleID); got[0] != "req-3 expired " { // resolve {"expired":"turn_end"}: no via
		t.Fatalf("resolutions %v", got)
	}
	r.term.wait(t, "the expired card", func(m wireMsg) bool {
		return m.Permission != nil && m.Permission.Outcome == "Expired: the turn ended before an answer" &&
			m.Permission.Fix == "Claude will ask again if it still needs it"
	})
	r.term.send(t, wireMsg{Type: msgAnswer, RequestID: "req-3", Allow: true})
	r.syncTerm(t)
	if _, a, _ := r.driver.got(); len(a) != 0 {
		t.Fatalf("a late answer reached the agent: %+v", a)
	}
}

// A secret in the summary never leaves the host.
func TestHostPermissionSummaryRedacted(t *testing.T) {
	r := startHost(t)
	r.driver.emit(Report{Kind: ReportTurnStart})
	secret := "sk-ant-api03-" + strings.Repeat("A", 90)
	r.driver.emit(Report{Kind: ReportPermission, Permission: Permission{RequestID: "req-4", Tool: "Bash", Summary: "curl -H 'x-api-key: " + secret + "'"}})
	streamtest.WaitFor(t, "the open", func() bool { return len(r.console.Opened(consoleID)) == 1 })
	open := string(r.console.Opened(consoleID)[0])
	if strings.Contains(open, secret) || !strings.Contains(open, `"open":{`) || !strings.Contains(open, `"summaryRedacted":true`) {
		t.Fatalf("open %s", open)
	}
}

// entire-api refuses a call for good with a 400 (its handler's checks) or
// huma's 422 (a body that breaks the route's schema): the queue reports
// it and moves on, without retrying; a 5xx is retried.
func TestCallQueueRefusalsAreNotRetried(t *testing.T) {
	t.Parallel()
	var reports []string
	var mu sync.Mutex
	q := newCallQueue(t.Context(), &group{}, func(s string) { mu.Lock(); reports = append(reports, s); mu.Unlock() })
	calls := map[string]int{}
	answer := map[string]int{"bad body": http.StatusUnprocessableEntity, "bad field": http.StatusBadRequest, "flaky": http.StatusServiceUnavailable}
	for _, what := range []string{"bad body", "bad field", "flaky"} {
		q.add(what, func(context.Context) error {
			mu.Lock()
			defer mu.Unlock()
			calls[what]++
			if what == "flaky" && calls[what] > 1 {
				return nil
			}
			return &livestream.ReadError{StatusCode: answer[what]}
		})
	}
	streamtest.WaitFor(t, "the queue to empty", func() bool { q.mu.Lock(); defer q.mu.Unlock(); return len(q.calls) == 0 })
	mu.Lock()
	defer mu.Unlock()
	if calls["bad body"] != 1 || calls["bad field"] != 1 || calls["flaky"] != 2 || len(reports) != 2 {
		t.Fatalf("calls %v, reports %q: want each refusal once and reported, the 503 retried", calls, reports)
	}
}

// A 403 (or a 400 or 422) on the host channel is final: web control
// stops, said once, and it is not taken for a network drop.
func TestHostChannelRefusedForGood(t *testing.T) {
	for _, status := range []int{http.StatusForbidden, http.StatusUnprocessableEntity} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			dir := streamtest.Checkout(t)
			console, api := streamtest.NewConsole(t, streamtest.ConsoleOptions{})
			console.RefuseChannel(status)
			r := startHostOn(t, dir, console, api)
			r.term.wait(t, "the refusal", func(m wireMsg) bool {
				return m.Line != nil && strings.HasPrefix(m.Line.Text, "Web control is off: the server refused this session's channel")
			})
			r.term.wait(t, "the status", func(m wireMsg) bool { return m.Status != nil && m.Status.WebControl == "off" })
			r.term.mu.Lock()
			defer r.term.mu.Unlock()
			for _, m := range r.term.msgs {
				if m.Line != nil && strings.Contains(m.Line.Text, "Reconnecting") {
					t.Fatalf("a refusal was shown as a drop: %+v", m.Line)
				}
			}
		})
	}
}

// A turn the host didn't start (a background task's, or one Claude began
// on its own) is a turn all the same: turn.start, then turn.end.
func TestHostAcceptsATurnItDidNotStart(t *testing.T) {
	r := startHost(t)
	r.driver.emit(Report{Kind: ReportTurnStart})
	turn := r.term.wait(t, "the turn", func(m wireMsg) bool { return m.Turn != nil && m.Turn.Active }).Turn.ID
	r.driver.emit(Report{Kind: ReportTurnEnd, Reason: TurnCompleted})
	streamtest.WaitFor(t, "turn.end", func() bool { return r.console.EventBody(consoleID, "turn.end") != nil })
	if p, _, _ := r.driver.got(); len(p) != 0 {
		t.Fatalf("prompts %q, want none", p)
	}
	for kind, want := range map[string]string{
		"turn.start": `{"turnId":"` + turn + `"}`,
		"turn.end":   `{"reason":"completed","turnId":"` + turn + `"}`,
	} {
		if got := string(r.console.EventBody(consoleID, kind)); got != want {
			t.Errorf("%s %s, want %s", kind, got, want)
		}
	}
}

// A 429 (or 408) on the host channel is retried, not final: once it
// clears, web control works.
func TestHostChannelBusyIsRetried(t *testing.T) {
	dir := streamtest.Checkout(t)
	console, api := streamtest.NewConsole(t, streamtest.ConsoleOptions{})
	console.RefuseChannel(http.StatusTooManyRequests)
	r := startHostOn(t, dir, console, api)
	r.term.wait(t, "the drop", func(m wireMsg) bool { return m.Line != nil && strings.Contains(m.Line.Text, "Reconnecting") })
	console.RefuseChannel(0)
	streamtest.WaitFor(t, "connected", func() bool { return console.Connected(consoleID) })
	console.WebPrompt(consoleID, "from the web")
	streamtest.WaitFor(t, "the web prompt", func() bool { p, _, _ := r.driver.got(); return slices.Contains(p, "from the web") })
	r.term.mu.Lock()
	defer r.term.mu.Unlock()
	for _, m := range r.term.msgs {
		if m.Line != nil && strings.HasPrefix(m.Line.Text, "Web control is off") {
			t.Fatalf("a 429 stopped web control: %+v", m.Line)
		}
	}
}

// A state replaced while the previous one is in flight still goes out
// (the session's last "ended" included), and replacing one session's
// state never drops another's (/clear's old session ends, then the new
// one's state).
func TestCallQueueKeepsTheLatestState(t *testing.T) {
	t.Parallel()
	q := newCallQueue(t.Context(), &group{}, func(string) {})
	var mu sync.Mutex
	var sent []string
	inFlight, release := make(chan struct{}), make(chan struct{})
	record := func(what string) func(context.Context) error {
		return func(context.Context) error {
			mu.Lock()
			sent = append(sent, what)
			mu.Unlock()
			return nil
		}
	}
	q.replace("state:old", func(context.Context) error {
		close(inFlight)
		<-release
		return record("old active")(t.Context())
	})
	<-inFlight
	q.replace("state:old", record("old ended")) // while "old active" is in flight
	q.replace("state:new", record("new idle"))
	close(release)
	streamtest.WaitFor(t, "the states", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(sent) == 3
	})
	q.drain(time.Second)
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(sent, []string{"old active", "old ended", "new idle"}) {
		t.Fatalf("sent %q", sent)
	}
}

// The host's context ending (the command cancelled) still ends the agent
// and sends the session's last state.
func TestHostEndsTheAgentWhenItsContextEnds(t *testing.T) {
	dir := streamtest.Checkout(t)
	console, api := streamtest.NewConsole(t, streamtest.ConsoleOptions{})
	streamtest.LiveEnv(t, dir, "", api, t.TempDir())
	project, err := ResolveCheckout(t.Context(), ".")
	if err != nil {
		t.Fatal(err)
	}
	d := newFakeDriver()
	client := livestream.NewClient(livestream.Config{Credentials: newCredentials(Options{}, project.Repo)})
	t.Cleanup(client.Close)
	ctx, cancel := context.WithCancel(t.Context())
	h := newHost(ctx, ConsoleConfig{Project: project, Status: NewStatus(io.Discard, "Claude", "claude", ""), Agent: "Claude",
		Program: "claude", SessionID: consoleID, Driver: d, Machine: "devbox", Failures: testFailures}, client)
	if err := h.connect(); err != nil {
		t.Fatal(err)
	}
	if err := d.Start(ctx, consoleID, false, h.onReport); err != nil {
		t.Fatal(err)
	}
	newTerm(h) // its terminal.attached says the loop runs
	done := make(chan error, 1)
	go func() { done <- h.run() }()
	streamtest.WaitFor(t, "the loop", func() bool { return slices.Contains(console.HostEvents(consoleID), "terminal.attached") })
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	select {
	case <-d.Done():
	default:
		t.Fatal("the agent was left running")
	}
	var st struct {
		Phase string `json:"phase"`
	}
	if err := json.Unmarshal(console.LastState(consoleID), &st); err != nil || st.Phase != "ended" {
		t.Fatalf("last state %s (%v), want ended", console.LastState(consoleID), err)
	}
}

// Web prompts waiting for their ack (entire-api slow to answer) never
// block the host's loop: handing them to the deliverer returns at once,
// however many wait.
func TestHostLoopNeverWaitsForTheDeliverer(t *testing.T) {
	dir := streamtest.Checkout(t)
	console, api := streamtest.NewConsole(t, streamtest.ConsoleOptions{})
	streamtest.LiveEnv(t, dir, "", api, t.TempDir())
	project, err := ResolveCheckout(t.Context(), ".")
	if err != nil {
		t.Fatal(err)
	}
	client := livestream.NewClient(livestream.Config{Credentials: newCredentials(Options{}, project.Repo)})
	t.Cleanup(client.Close)
	h := newHost(t.Context(), ConsoleConfig{Project: project, Status: NewStatus(io.Discard, "Claude", "claude", ""), Agent: "Claude",
		Program: "claude", SessionID: consoleID, Driver: newFakeDriver(), Machine: "devbox"}, client)
	t.Cleanup(h.cancel)
	console.HoldAcks(true)
	t.Cleanup(func() { console.HoldAcks(false) })
	// As RunConsole does before the host serves: the deliverer, which may
	// start only after the test ends, then reads the state without
	// creating its folder in the checkout being removed.
	if err := updateConsoleState(project.Repo, consoleID, func(st *consoleState) { st.Running = true }); err != nil {
		t.Fatal(err)
	}
	h.web = true
	h.serve() // the deliverer, its first ack held
	handed := make(chan struct{})
	go func() { // what the loop does with a snapshot or pushed prompts
		for i := range 1000 {
			h.fromWeb(livestream.ConsoleCommand{Kind: msgPrompt, Seq: int64(i + 1), Text: "p"})
		}
		close(handed)
	}()
	select {
	case <-handed:
	case <-time.After(10 * time.Second):
		t.Fatal("the loop blocked handing web prompts to a held deliverer")
	}
}

// A failure carries the values that mean something for it: the minimum
// version only for a version failure, never the agent's stderr.
func TestHostFailureValues(t *testing.T) {
	t.Parallel()
	h := newHost(t.Context(), ConsoleConfig{Project: &Checkout{Repo: "/r"}, Status: NewStatus(io.Discard, "Claude", "claude", ""),
		Agent: "Claude", Program: "claude", SessionID: consoleID, Machine: "devbox", MinVersion: "2.1.333", Failures: testFailures}, nil)
	t.Cleanup(h.cancel)
	if v := h.failure(Failure{Kind: testFailures.Exited, LastErrorLine: "boom"}).Values(); v["minVersion"] != "" || v["machine"] != "devbox" || len(v) != 3 {
		t.Fatalf("claude_exited values %v", v)
	}
	if v := h.failure(Failure{Kind: testFailures.TooOld, Version: "2.1.300"}).Values(); v["minVersion"] != "2.1.333" {
		t.Fatalf("claude_version values %v", v)
	}
}

// The host reports the agent's mode, version and model (from its turns)
// and its running subagents, in its state and on the status line.
func TestHostReportsTheAgent(t *testing.T) {
	r := startHost(t)
	r.driver.emit(Report{Kind: ReportTurnStart, Version: "2.1.333", PermissionMode: "auto", ModeLabel: "Auto mode", Model: "claude-haiku-5-5"})
	r.driver.emit(Report{Kind: ReportSubagents, Subagents: []RunningSubagent{{ID: "t1", Description: "find the race", Type: "Explore", ToolUseID: "toolu_A"}}})
	var st struct {
		PermissionMode string `json:"permissionMode"`
		Agent          struct {
			Name    string `json:"name"`
			Version string `json:"version"`
			Model   string `json:"model"`
		} `json:"agent"`
		Subagents []struct {
			ID        string `json:"id"`
			Type      string `json:"type"`
			ToolUseID string `json:"toolUseId"`
		} `json:"subagents"`
		SubagentsRunning int `json:"subagentsRunning"`
	}
	streamtest.WaitFor(t, "the state", func() bool {
		return json.Unmarshal(r.console.LastState(consoleID), &st) == nil && len(st.Subagents) == 1
	})
	if st.PermissionMode != "auto" || st.Agent.Name != "claude-code" || st.Agent.Version != "2.1.333" || st.Agent.Model != "claude-haiku-5-5" ||
		st.Subagents[0].Type != "Explore" || st.Subagents[0].ToolUseID != "toolu_A" || st.SubagentsRunning != 1 {
		t.Fatalf("state %+v", st)
	}
	r.term.wait(t, "the status line", func(m wireMsg) bool {
		return m.Status != nil && m.Status.Mode == "Auto mode" && m.Status.Agent == "Claude Code 2.1.333"
	})
	// A foreground subagent ends with its turn.
	r.driver.emit(Report{Kind: ReportTurnEnd, Reason: TurnCompleted})
	streamtest.WaitFor(t, "no subagent", func() bool {
		return json.Unmarshal(r.console.LastState(consoleID), &st) == nil && len(st.Subagents) == 0
	})
}

// The channel's forbidden is checked with a fresh host/state before web
// control stops: a 403 confirms it; a 503 (or the network) is retried, and
// the channel comes back.
func TestHostForbiddenIsConfirmed(t *testing.T) {
	t.Run("confirmed", func(t *testing.T) {
		r := startHost(t)
		streamtest.WaitFor(t, "the channel", func() bool { return r.console.Connected(consoleID) })
		r.console.RefuseState(http.StatusForbidden)
		r.console.Forbid(consoleID)
		r.term.wait(t, "web control off", func(m wireMsg) bool { return m.Status != nil && m.Status.WebControl == "off" })
	})
	t.Run("transient", func(t *testing.T) {
		r := startHost(t)
		streamtest.WaitFor(t, "the channel", func() bool { return r.console.Connected(consoleID) })
		r.console.RefuseState(http.StatusServiceUnavailable)
		r.console.Forbid(consoleID)
		streamtest.WaitFor(t, "the host's check", func() bool { return r.console.StateRefusals() > 0 })
		r.console.RefuseState(0)
		streamtest.WaitFor(t, "the channel back", func() bool { return r.console.Connects(consoleID) == 2 && r.console.Connected(consoleID) })
		r.console.WebPrompt(consoleID, "still on")
		streamtest.WaitFor(t, "the web prompt", func() bool { p, _, _ := r.driver.got(); return slices.Contains(p, "still on") })
	})
	// The channel keeps being forbidden while host/state is allowed:
	// the host reconnects with a growing wait, not in a tight loop.
	t.Run("repeated", func(t *testing.T) {
		var mu sync.Mutex
		var waits []time.Duration
		r := startHost(t, func(h *host) {
			h.channelWait = func(d time.Duration) { mu.Lock(); waits = append(waits, d); mu.Unlock() }
		})
		streamtest.WaitFor(t, "the channel", func() bool { return r.console.Connected(consoleID) })
		r.console.ForbidChannel(true)
		r.console.Forbid(consoleID)
		const n = 6
		streamtest.WaitFor(t, "the channel's retries", func() bool { mu.Lock(); defer mu.Unlock(); return len(waits) >= n })
		mu.Lock()
		got := slices.Clone(waits[:n])
		mu.Unlock()
		for i, w := range got {
			if want := min(retryFirst<<i, retryMax); w != want {
				t.Fatalf("waits %v: the forbidden channel's retries don't grow (want %v at %d)", got, want, i)
			}
		}
		r.console.ForbidChannel(false)
		streamtest.WaitFor(t, "the channel back", func() bool { return r.console.Connected(consoleID) })
	})
}

// A prompt written while a turn runs (a web one, a slash command Claude
// never echoes) is read at that turn's end, before turn.end.
func TestHostMidTurnPromptReadAtTurnEnd(t *testing.T) {
	r := startHost(t)
	streamtest.WaitFor(t, "the channel", func() bool { return r.console.Connected(consoleID) })
	r.driver.emit(Report{Kind: ReportTurnStart, Version: "2.1.333"})
	seq := r.console.WebPrompt(consoleID, "/cost")
	streamtest.WaitFor(t, "/cost written", func() bool { p, _, _ := r.driver.got(); return len(p) == 1 })
	r.driver.emit(Report{Kind: ReportTurnEnd, Reason: TurnCompleted})
	streamtest.WaitFor(t, "turn.end", func() bool { return r.console.EventBody(consoleID, "turn.end") != nil })
	got := r.console.HostEvents(consoleID)
	if !slices.Equal(got[len(got)-2:], []string{"prompt.read", "turn.end"}) {
		t.Fatalf("events %v: want prompt.read right before turn.end", got)
	}
	if b := string(r.console.EventBody(consoleID, "prompt.read")); b != fmt.Sprintf(`{"seq":%d}`, seq) {
		t.Fatalf("prompt.read %s", b)
	}
}

// An expired login is a state the host retries on its retry policy until
// it works: a transcript stream's 401 alone, with the channel still up,
// recovers too, and the channel is left as it was.
func TestHostLoginRetriedUntilItWorks(t *testing.T) {
	r := startHost(t)
	streamtest.WaitFor(t, "the channel", func() bool { return r.console.Connected(consoleID) })
	r.console.SetUnauthorized(true)
	r.h.post(evChannel{errTranscript401})
	r.term.wait(t, "login expired", func(m wireMsg) bool { return m.Line != nil && strings.HasPrefix(m.Line.Text, "Entire login expired") })
	r.console.SetUnauthorized(false)
	r.term.wait(t, "login back", func(m wireMsg) bool {
		return m.Line != nil && m.Line.Text == "Entire login works again; the web can see and control this session"
	})
	if n := r.console.Connects(consoleID); n != 1 {
		t.Fatalf("%d channel connects: the channel, still up, must not be opened again", n)
	}
}

// line is an agent message of one text line.
func line(text string) Report {
	return Report{Kind: ReportMessage, Message: Message{Role: "assistant", Parts: []Part{{Kind: partText, Text: text}}}}
}

// added waits until the host's message list numbered n entries.
func (r *hostRig) added(t *testing.T, n int64) {
	t.Helper()
	streamtest.WaitFor(t, fmt.Sprintf("%d entries", n), func() bool {
		r.h.msgs.mu.Lock()
		defer r.h.msgs.mu.Unlock()
		return r.h.msgs.next-1 >= n
	})
}

func (r *hostRig) entries() int64 {
	r.h.msgs.mu.Lock()
	defer r.h.msgs.mu.Unlock()
	return r.h.msgs.next - 1
}

// A terminal that stops reading is never dropped and never holds the host
// up: the session goes on, and once it reads again it gets the state and
// the kept entries, up to the latest, and is still attached.
func TestHostSlowTerminalCatchesUp(t *testing.T) {
	r := startHost(t, keeping(5))
	a, b := net.Pipe() // nobody reads b yet: the writer blocks on its first write
	r.h.attach(a)
	base := r.entries()
	for i := range 30 {
		r.driver.emit(line(fmt.Sprintf("line %d", i)))
	}
	r.added(t, base+30)
	// The host went on meanwhile: the first terminal saw it all.
	r.term.wait(t, "the last line on the first terminal", func(m wireMsg) bool { return m.Line != nil && m.Line.Text == "line 29" })
	slow := &testTerm{conn: b}
	go func() {
		dec := json.NewDecoder(bufio.NewReader(b))
		for {
			var m wireMsg
			if dec.Decode(&m) != nil {
				return
			}
			slow.mu.Lock()
			slow.msgs = append(slow.msgs, m)
			slow.mu.Unlock()
		}
	}()
	slow.wait(t, "the last line on the slow terminal", func(m wireMsg) bool { return m.Line != nil && m.Line.Text == "line 29" })
	slow.mu.Lock()
	states := 0
	for _, m := range slow.msgs {
		if m.Type == msgState {
			states++
		}
	}
	slow.mu.Unlock()
	if states == 0 { // on attaching, and again if it fell behind before its first write
		t.Fatalf("no state: %+v", slow.msgs)
	}
	// Still attached: what it types reaches the agent, and it sees it.
	slow.send(t, wireMsg{Type: msgPrompt, Text: "still here"})
	slow.wait(t, "its prompt", func(m wireMsg) bool { return m.Line != nil && m.Line.Text == "still here" })
}

// Two terminals both see a permission and its resolution; the first
// answer wins, the other changes nothing.
func TestHostTwoTerminalsSeeAPermission(t *testing.T) {
	r := startHost(t)
	other := newTerm(r.h)
	r.driver.emit(Report{Kind: ReportTurnStart})
	r.driver.emit(permissionReport("req-7"))
	for _, tt := range []*testTerm{r.term, other} {
		tt.wait(t, "the card", func(m wireMsg) bool {
			return m.Permission != nil && m.Permission.RequestID == "req-7" && m.Permission.Outcome == ""
		})
	}
	other.send(t, wireMsg{Type: msgAnswer, RequestID: "req-7", Allow: true})
	streamtest.WaitFor(t, "the answer", func() bool { _, a, _ := r.driver.got(); return len(a) == 1 })
	r.term.send(t, wireMsg{Type: msgAnswer, RequestID: "req-7", Reason: "too late"})
	r.syncTerm(t)
	if _, a, _ := r.driver.got(); len(a) != 1 || !a[0].Allow {
		t.Fatalf("answers %+v, want the first, an allow", a)
	}
	for _, tt := range []*testTerm{r.term, other} {
		tt.wait(t, "the resolution", func(m wireMsg) bool {
			return m.Permission != nil && m.Permission.RequestID == "req-7" && m.Permission.Outcome == "Allowed in terminal"
		})
	}
}

// A terminal attaching after more entries than are kept gets the state
// (the status, and a permission opened before the kept entries and still
// open) and then the kept entries, up to the latest.
func TestHostFreshTerminalAfterManyEntries(t *testing.T) {
	r := startHost(t, keeping(5))
	r.driver.emit(Report{Kind: ReportTurnStart})
	r.driver.emit(permissionReport("req-9"))
	for i := range 20 {
		r.driver.emit(line(fmt.Sprintf("line %d", i)))
	}
	r.term.wait(t, "the last line", func(m wireMsg) bool { return m.Line != nil && m.Line.Text == "line 19" })
	late := newTerm(r.h)
	late.wait(t, "the last line", func(m wireMsg) bool { return m.Line != nil && m.Line.Text == "line 19" })
	late.mu.Lock()
	defer late.mu.Unlock()
	first := late.msgs[0]
	if first.Type != msgState || first.Status == nil || first.Status.Phase != phaseActive ||
		len(first.Lines) != 1 || first.Lines[0].Permission.RequestID != "req-9" {
		t.Fatalf("first message %+v, want the state with the open permission", first)
	}
	var shown []string
	for _, m := range late.msgs[2:] { // after the state and its permission
		if m.Line != nil {
			shown = append(shown, m.Line.Text)
		}
	}
	if len(shown) > 5 || shown[len(shown)-1] != "line 19" || slices.Contains(shown, "line 0") {
		t.Fatalf("lines %q, want the kept ones, up to line 19", shown)
	}
}

// Two terminals on one session: a prompt typed in one shows in the
// other, and either answers a permission (the first answer wins).
func TestHostTwoTerminalsSeeEachOther(t *testing.T) {
	r := startHost(t)
	b := newTerm(r.h)
	streamtest.WaitFor(t, "two terminals", func() bool {
		return strings.Count(strings.Join(r.console.HostEvents(consoleID), " "), "terminal.attached") == 2
	})
	r.term.send(t, wireMsg{Type: msgPrompt, Text: "from A"})
	b.wait(t, "A's prompt in B", func(m wireMsg) bool { return m.Line != nil && m.Line.Kind == linePrompt && m.Line.Text == "from A" })
	r.driver.emit(Report{Kind: ReportTurnStart})
	r.driver.emit(permissionReport("req-ab"))
	r.term.wait(t, "the card in A", func(m wireMsg) bool { return m.Permission != nil && m.Permission.Outcome == "" })
	b.send(t, wireMsg{Type: msgAnswer, RequestID: "req-ab", Allow: true})
	r.term.wait(t, "B's answer in A", func(m wireMsg) bool { return m.Permission != nil && m.Permission.Outcome == "Allowed in terminal" })
	if _, a, _ := r.driver.got(); len(a) != 1 || !a[0].Allow {
		t.Fatalf("answers %+v", a)
	}
}

// A terminal that detaches leaves the session running: Claude isn't
// ended, the control log says so, and web prompts are still written.
func TestHostDetachKeepsRunning(t *testing.T) {
	r := startHost(t)
	r.term.wait(t, "the history", func(m wireMsg) bool { return m.Type == msgState && m.Ref == "claude:"+consoleID })
	r.term.send(t, wireMsg{Type: msgDetach})
	r.term.wait(t, "detached", func(m wireMsg) bool { return m.Type == msgDetached })
	streamtest.WaitFor(t, "terminal.detached", func() bool { return slices.Contains(r.console.HostEvents(consoleID), "terminal.detached") })
	r.console.WebPrompt(consoleID, "while detached")
	streamtest.WaitFor(t, "the web prompt", func() bool { p, _, _ := r.driver.got(); return slices.Contains(p, "while detached") })
	select {
	case <-r.driver.Done():
		t.Fatal("detaching ended Claude")
	default:
	}
	var st struct {
		Terminals int `json:"terminalsAttached"`
	}
	streamtest.WaitFor(t, "no terminal in the state", func() bool {
		return json.Unmarshal(r.console.LastState(consoleID), &st) == nil && st.Terminals == 0
	})
}

// A terminal that attaches once the session ended (the host shutting
// down) hears so at once: no hang.
func TestHostAttachAfterTheEnd(t *testing.T) {
	r := startHost(t)
	r.term.send(t, wireMsg{Type: msgPrompt, Text: "/exit"})
	if err := <-r.done; err != nil {
		t.Fatal(err)
	}
	r.done <- nil // for the cleanup
	late := newTerm(r.h)
	late.wait(t, "the end", func(m wireMsg) bool { return m.Type == msgEnded })
}

// A terminal attaching while the session ends hears it ended, even when
// its attach decided the loop ran just before the loop ended and finish
// turned the waiting terminals away.
func TestHostAttachRacingTheEnd(t *testing.T) {
	r := startHost(t)
	ended := make(chan struct{})
	r.h.beforeAttach = func() { <-ended } // the attach found the loop running; it ends now
	late := make(chan *testTerm, 1)
	go func() { late <- newTerm(r.h) }()
	r.term.send(t, wireMsg{Type: msgPrompt, Text: "/exit"})
	if err := <-r.done; err != nil {
		t.Fatal(err)
	}
	r.done <- nil // for the cleanup
	close(ended)
	(<-late).wait(t, "the end", func(m wireMsg) bool { return m.Type == msgEnded })
}

// A terminal hears the session ended, with the agent's exit code, before
// its connection closes, even one slow to read: closeTerminals waits for
// its writer, as the host's process exits right after it (and closes the
// connection).
func TestHostCloseTerminalsWaitsForTheEnd(t *testing.T) {
	r := startHost(t)
	host, slow := net.Pipe() // slow isn't read until the session ended
	t.Cleanup(func() { _ = slow.Close() })
	r.h.attach(host)
	streamtest.WaitFor(t, "two terminals", func() bool {
		return strings.Count(strings.Join(r.console.HostEvents(consoleID), " "), "terminal.attached") == 2
	})
	r.term.send(t, wireMsg{Type: msgPrompt, Text: "/exit"})
	if err := <-r.done; err != nil {
		t.Fatal(err)
	}
	r.done <- nil // for the cleanup
	last := make(chan wireMsg, 1)
	go func() {
		time.Sleep(50 * time.Millisecond) // a terminal slow to read
		var prev wireMsg
		dec := json.NewDecoder(slow)
		for {
			var m wireMsg
			if dec.Decode(&m) != nil {
				break
			}
			prev = m
		}
		last <- prev
	}()
	r.h.closeTerminals()
	_ = host.Close() // the host's process exits
	if m := <-last; m.Type != msgEnded {
		t.Fatalf("the terminal's last message before its connection closed: %+v, want %q", m, msgEnded)
	}
}

// A terminal that stops reading never holds its writer (nor its
// connection): ended by the host, its writer gives up after termFlush.
func TestTermConnStuckTerminalIsReleased(t *testing.T) {
	flush := termFlush
	termFlush = 100 * time.Millisecond
	t.Cleanup(func() { termFlush = flush })
	a, b := net.Pipe() // b is never read: the writer blocks on its first message
	t.Cleanup(func() { _ = b.Close() })
	l := newMsgList(10)
	l.add(textEntry("x"))
	c := newTermConn(a, wireMsg{})
	done := make(chan struct{})
	go func() { defer close(done); c.write(l) }()
	c.end(&wireMsg{Type: msgEnded})
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the writer is still blocked on a terminal that stopped reading")
	}
}

// ended waits for the host to end by itself.
func (r *hostRig) ended(t *testing.T) {
	t.Helper()
	select {
	case err := <-r.done:
		r.done <- err // for the cleanup
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the session did not end")
	}
}

// An agent that stopped reading its input never holds the host: with a
// prompt's write blocked, /exit still ends the session (the agent's end
// fails the write).
func TestHostEndsWhileAWriteBlocks(t *testing.T) {
	writeWait = time.Millisecond
	t.Cleanup(func() { writeWait = 5 * time.Second })
	r := startHost(t, func(h *host) {
		if d, ok := h.cfg.Driver.(*fakeDriver); ok {
			d.blockPrompts = true
		}
	})
	r.term.send(t, wireMsg{Type: msgPrompt, Text: "never read"})
	r.term.send(t, wireMsg{Type: msgPrompt, Text: "/exit"})
	r.ended(t)
}

// The host's end joins every goroutine it started (join, once its
// terminals are closed): the call queue, the channel, the deliverer, the
// agent's writer, each terminal's reader and writer.
func TestHostEndJoinsItsGoroutines(t *testing.T) {
	r := startHost(t)
	streamtest.WaitFor(t, "the channel", func() bool { return r.console.Connected(consoleID) })
	r.term.send(t, wireMsg{Type: msgPrompt, Text: "/exit"})
	r.ended(t)
	r.h.closeTerminals() // as RunConsole does, once the transcript is finished
	r.h.join()
	if n := r.h.g.running(); n != 0 {
		t.Fatalf("%d of the host's goroutines still run after its end", n)
	}
}

// Every host/state after the claim goes through the call queue, one at a
// time: while the session isn't open yet, the state that opens the channel
// and the loop's newer states never race (an older one landing last).
func TestHostStatesGoThroughTheQueue(t *testing.T) {
	dir := streamtest.Checkout(t)
	console, api := streamtest.NewConsole(t, streamtest.ConsoleOptions{OpenOnTranscript: true})
	console.HoldStatesAfter(1) // the claim answers no_live_session; every later state waits
	r := startHostOn(t, dir, console, api)
	r.driver.emit(Report{Kind: ReportTurnStart}) // a newer state
	streamtest.WaitFor(t, "a state held", func() bool { return console.StatesWaiting() > 0 })
	console.Open(consoleID) // what the queue holds behind the held state could go now
	r.syncTerm(t)           // the loop queued its states
	r.syncTerm(t)
	if n := console.MaxStatesInFlight(); n != 1 {
		t.Fatalf("%d host/state calls at once: one went around the queue", n)
	}
	console.ReleaseStates()
	streamtest.WaitFor(t, "the channel", func() bool { return r.console.Connected(consoleID) })
	var st struct {
		Phase string `json:"phase"`
	}
	streamtest.WaitFor(t, "the latest state", func() bool {
		return json.Unmarshal(console.LastState(consoleID), &st) == nil && st.Phase == phaseActive
	})
}

// The login's return never holds the loop: what it restarts (the live
// stream: network calls) runs off it.
func TestHostLoginBackNeverHoldsTheLoop(t *testing.T) {
	release := make(chan struct{})
	r := startHost(t, func(h *host) { h.onLogin = func() { <-release } })
	t.Cleanup(func() { close(release) })
	streamtest.WaitFor(t, "the channel", func() bool { return r.console.Connected(consoleID) })
	r.console.SetUnauthorized(true)
	r.h.post(evChannel{errTranscript401})
	r.term.wait(t, "login expired", func(m wireMsg) bool { return m.Line != nil && strings.HasPrefix(m.Line.Text, "Entire login expired") })
	r.console.SetUnauthorized(false)
	r.term.wait(t, "login back", func(m wireMsg) bool {
		return m.Line != nil && m.Line.Text == "Entire login works again; the web can see and control this session"
	})
	r.syncTerm(t) // the loop goes on while the restart waits
}

// The agent crashing while the session ends (a non-zero exit the driver
// didn't cause) is still a failure, sent and shown.
func TestHostCrashDuringTheEndIsAFailure(t *testing.T) {
	r := startHost(t, func(h *host) {
		if d, ok := h.cfg.Driver.(*fakeDriver); ok {
			d.endExit = &AgentExit{Code: 2, LastLine: "panic: boom"}
		}
	})
	r.term.send(t, wireMsg{Type: msgPrompt, Text: "/exit"})
	r.ended(t)
	var failure struct {
		Kind string `json:"kind"`
	}
	if err := json.Unmarshal(r.console.EventBody(consoleID, "failure"), &failure); err != nil || failure.Kind != "claude_exited" {
		t.Fatalf("failure %s (%v), want claude_exited", r.console.EventBody(consoleID, "failure"), err)
	}
	if r.h.exitCode != 2 {
		t.Fatalf("exit code %d, want the agent's 2", r.h.exitCode)
	}
}

// host/state's after goes out even when the state that first carried it
// is replaced in the queue by a newer one before it was sent.
func TestHostAfterIsKeptUntilSent(t *testing.T) {
	r := startHost(t)
	streamtest.WaitFor(t, "the channel", func() bool { return r.console.Connected(consoleID) })
	r.syncTerm(t) // the first states went out
	streamtest.WaitFor(t, "the queue empty", func() bool { return r.h.calls.drain(0) })
	r.console.HoldStatesAfter(0)
	r.driver.emit(Report{Kind: ReportTurnStart}) // a state, held in flight
	streamtest.WaitFor(t, "a state held", func() bool { return r.console.StatesWaiting() == 1 })
	r.console.Drop(consoleID)
	r.term.wait(t, "reconnected", func(m wireMsg) bool { return m.Line != nil && m.Line.Text == "Reconnected to Entire" })
	r.driver.emit(Report{Kind: ReportTasks})                          // the state that carries after, queued
	r.driver.emit(Report{Kind: ReportTurnEnd, Reason: TurnCompleted}) // a newer one replaces it before it is sent
	r.syncTerm(t)
	n := len(r.console.States(consoleID))
	r.console.ReleaseStates()
	streamtest.WaitFor(t, "the held state and the newest", func() bool { return len(r.console.States(consoleID)) >= n+2 })
	for _, b := range r.console.States(consoleID) {
		if strings.Contains(string(b), `"after":"reconnect"`) {
			return
		}
	}
	t.Fatalf("no host/state said after reconnect: %s", r.console.States(consoleID))
}

// A refused web command is read (prompt.read with its seq), so the page
// doesn't leave it waiting; the web prompts sent just before it are
// written as usual.
func TestHostRefusedWebCommandIsRead(t *testing.T) {
	r := startHost(t)
	streamtest.WaitFor(t, "the channel", func() bool { return r.console.Connected(consoleID) })
	r.console.WebPrompt(consoleID, "first")
	seq := r.console.WebPrompt(consoleID, "/clear")
	streamtest.WaitFor(t, "prompt.read", func() bool { return r.console.EventBody(consoleID, "prompt.read") != nil })
	if b := string(r.console.EventBody(consoleID, "prompt.read")); b != fmt.Sprintf(`{"seq":%d}`, seq) {
		t.Fatalf("prompt.read %s, want the refused command's seq %d", b, seq)
	}
	if p, _, _ := r.driver.got(); !slices.Equal(p, []string{"first"}) {
		t.Fatalf("prompts %q", p)
	}
}

// A background subagent's permission request outlives the turn that
// started it: it can still be answered after the turn's end, and expires
// once the subagent is gone.
func TestHostBackgroundSubagentPermissionOutlivesTheTurn(t *testing.T) {
	r := startHost(t)
	r.driver.emit(Report{Kind: ReportTurnStart})
	r.driver.emit(Report{Kind: ReportSubagents, Subagents: []RunningSubagent{{ID: "t1", Description: "watch the build", Background: true}}})
	r.driver.emit(Report{Kind: ReportPermission, Permission: Permission{RequestID: "req-bg", Tool: "Bash", Summary: "make", SubagentID: "t1", Subagent: "watch the build"}})
	r.driver.emit(Report{Kind: ReportTurnEnd, Reason: TurnCompleted})
	r.syncTerm(t)
	if got := r.console.Resolutions(consoleID); len(got) != 0 {
		t.Fatalf("resolutions %v: the background subagent's request expired with the turn", got)
	}
	r.term.send(t, wireMsg{Type: msgAnswer, RequestID: "req-bg", Allow: true})
	streamtest.WaitFor(t, "the answer", func() bool { _, a, _ := r.driver.got(); return len(a) == 1 })
	// Another one, then the subagent ends: it expires.
	r.driver.emit(Report{Kind: ReportPermission, Permission: Permission{RequestID: "req-bg2", Tool: "Bash", Summary: "make test", SubagentID: "t1", Subagent: "watch the build"}})
	r.driver.emit(Report{Kind: ReportSubagents, Subagents: []RunningSubagent{}})
	streamtest.WaitFor(t, "the expiry", func() bool { return slices.Contains(r.console.Resolutions(consoleID), "req-bg2 expired ") })
}
