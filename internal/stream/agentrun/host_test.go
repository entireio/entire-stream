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
}

func newFakeDriver() *fakeDriver { return &fakeDriver{done: make(chan struct{})} }

func (d *fakeDriver) Start(_ context.Context, _ string, _ bool, on func(Report)) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.startErr != nil {
		return d.startErr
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

// attachTerm attaches a test terminal to h on an in-memory connection.
func attachTerm(h *host) *testTerm {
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
			term.msgs = append(term.msgs, m.Lines...) // a history's lines count as shown
			term.mu.Unlock()
		}
	}()
	h.attach(a)
	return term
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

// startHost runs a host for consoleID with web control on (unless
// noWeb), its console model as o says, and one terminal attached.
func startHost(t *testing.T, o streamtest.ConsoleOptions, noWeb bool) *hostRig {
	t.Helper()
	dir := streamtest.Checkout(t)
	console, api := streamtest.NewConsole(t, o)
	return startHostOn(t, dir, console, api, noWeb)
}

// startHostOn runs startHost's host on checkout dir and console.
func startHostOn(t *testing.T, dir string, console *streamtest.Console, api string, noWeb bool) *hostRig {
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
		Agent: "Claude", Product: "Claude Code", Program: "claude", AgentName: "claude-code", SessionID: consoleID, Web: !noWeb, Driver: d, Machine: "devbox"}, client)
	if err := h.connect(); err != nil {
		t.Fatal(err)
	}
	if err := d.Start(t.Context(), consoleID, false, h.onReport); err != nil {
		t.Fatal(err)
	}
	term := attachTerm(h)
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
	r := startHost(t, streamtest.ConsoleOptions{}, false)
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
	// Claude takes both in: prompt.read for each, the web one with its seq.
	r.driver.emit(Report{Kind: ReportTurnStart, Version: "2.1.333"})
	r.driver.emit(Report{Kind: ReportRead, Text: "fix the flaky test"})
	r.driver.emit(Report{Kind: ReportRead, Text: "also run the linter"})
	r.driver.emit(Report{Kind: ReportTurnEnd, Reason: TurnCompleted})
	streamtest.WaitFor(t, "the control events", func() bool { return len(r.console.HostEvents(consoleID)) >= 6 })
	want := []string{"terminal.attached", "prompt.sent", "turn.start", "prompt.read", "prompt.read", "turn.end"}
	if got := r.console.HostEvents(consoleID); !slices.Equal(got[:6], want) {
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
}

// A prompt sent while a turn runs is written at once, not queued, and
// says Claude reads it after the current step.
func TestHostMidTurnPromptWrittenAtOnce(t *testing.T) {
	r := startHost(t, streamtest.ConsoleOptions{}, false)
	r.driver.emit(Report{Kind: ReportTurnStart})
	r.term.send(t, wireMsg{Type: msgPrompt, Text: "also say BANANA"})
	streamtest.WaitFor(t, "the mid-turn prompt written", func() bool { p, _, _ := r.driver.got(); return len(p) == 1 })
	r.term.wait(t, "its note", func(m wireMsg) bool {
		return m.Line != nil && m.Line.Text == "also say BANANA" && m.Line.Note == "sent · Claude reads it after the current step"
	})
}

// A reconnect replays the snapshot; nothing already written is written
// again.
func TestHostNoPromptTwiceAcrossReconnect(t *testing.T) {
	r := startHost(t, streamtest.ConsoleOptions{}, false)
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
	r := startHost(t, streamtest.ConsoleOptions{}, false)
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

// --no-web: the host refuses web prompts, interrupts and answers, and
// reports webControl false (entire-api then refuses the page's actions
// with 409 web_control_off).
func TestHostNoWebRefusesTheWeb(t *testing.T) {
	r := startHost(t, streamtest.ConsoleOptions{}, true)
	r.driver.emit(Report{Kind: ReportTurnStart})
	streamtest.WaitFor(t, "the channel", func() bool { return r.console.Connected(consoleID) })
	r.console.WebPrompt(consoleID, "from the web")
	r.console.WebInterrupt(consoleID, "")
	r.syncWeb(t)
	if p, a, n := r.driver.got(); !slices.Equal(p, []string{syncPrompt}) || len(a) != 0 || n != 0 || len(r.console.Acks()) != 0 {
		t.Fatalf("prompts %q, answers %v, interrupts %d, acks %v: want none", p, a, n, r.console.Acks())
	}
	// No notice: entire-api refuses the page's actions before they reach
	// the host, and the status says view-only (the terminal's lines come
	// in order: the sync prompt's after any notice).
	r.term.wait(t, "the sync prompt shown", func(m wireMsg) bool { return m.Line != nil && m.Line.Text == syncPrompt })
	r.term.mu.Lock()
	notices := 0
	for _, m := range r.term.msgs {
		if m.Line != nil && m.Line.Kind == lineFailure && m.Line.Text == "Web control is off for this session: view only" {
			notices++
		}
	}
	r.term.mu.Unlock()
	if notices != 0 {
		t.Fatalf("%d web_control_off notices, want none", notices)
	}
	streamtest.WaitFor(t, "a state", func() bool { return r.console.LastState(consoleID) != nil })
	var st struct {
		WebControl bool `json:"webControl"`
	}
	if err := json.Unmarshal(r.console.LastState(consoleID), &st); err != nil {
		t.Fatal(err)
	}
	if st.WebControl {
		t.Fatal("a --no-web host reported webControl true")
	}
}

// An entire-api from before the console: the session runs, its prompts
// are written, and nothing is sent to the missing routes.
func TestHostOldServerRunsWithoutTheWeb(t *testing.T) {
	r := startHost(t, streamtest.ConsoleOptions{Old: true}, false)
	r.term.wait(t, "the old-server notice", func(m wireMsg) bool {
		return m.Line != nil && m.Line.Kind == "failure" && strings.Contains(m.Line.Text, "doesn't support web control")
	})
	r.term.send(t, wireMsg{Type: msgPrompt, Text: "hello"})
	streamtest.WaitFor(t, "the prompt", func() bool { p, _, _ := r.driver.got(); return len(p) == 1 })
	r.term.wait(t, "the status", func(m wireMsg) bool { return m.Status != nil && m.Status.WebControl == "unsupported" })
	if r.console.LastState(consoleID) != nil || len(r.console.HostEvents(consoleID)) != 0 {
		t.Fatal("a host on an old server called the console routes")
	}
}

func permissionReport(id string) Report {
	return Report{Kind: ReportPermission, Permission: Permission{RequestID: id, Tool: "Bash", Summary: "git push", Subagent: "Explore: find the race"}}
}

// Terminal first: the host allows; the web's later deny changes nothing;
// the API gets the host's outcome, via terminal.
func TestHostPermissionTerminalFirstWins(t *testing.T) {
	r := startHost(t, streamtest.ConsoleOptions{}, false)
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
	r := startHost(t, streamtest.ConsoleOptions{}, false)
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
	r := startHost(t, streamtest.ConsoleOptions{}, false)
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
	r := startHost(t, streamtest.ConsoleOptions{}, false)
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
	q := newCallQueue(t.Context(), func(s string) { mu.Lock(); reports = append(reports, s); mu.Unlock() })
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
			r := startHostOn(t, dir, console, api, false)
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
	r := startHost(t, streamtest.ConsoleOptions{}, false)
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
	r := startHostOn(t, dir, console, api, false)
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
	q := newCallQueue(t.Context(), func(string) {})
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
		Program: "claude", SessionID: consoleID, Web: true, Driver: d, Machine: "devbox"}, client)
	if err := h.connect(); err != nil {
		t.Fatal(err)
	}
	if err := d.Start(ctx, consoleID, false, h.onReport); err != nil {
		t.Fatal(err)
	}
	attachTerm(h) // its terminal.attached says the loop runs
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
		Program: "claude", SessionID: consoleID, Web: true, Driver: newFakeDriver(), Machine: "devbox"}, client)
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
// version only for a version failure (host_gone's had it).
func TestHostFailureValues(t *testing.T) {
	t.Parallel()
	h := newHost(t.Context(), ConsoleConfig{Project: &Checkout{Repo: "/r"}, Status: NewStatus(io.Discard, "Claude", "claude", ""),
		Agent: "Claude", Program: "claude", SessionID: consoleID, Machine: "devbox", MinVersion: "2.1.333"}, nil)
	t.Cleanup(h.cancel)
	if v := h.failure(Failure{Kind: FailHostGone}).Values(); v["minVersion"] != "" || v["machine"] != "devbox" {
		t.Fatalf("host_gone values %v", v)
	}
	if v := h.failure(Failure{Kind: FailClaudeVersion, Version: "2.1.300"}).Values(); v["minVersion"] != "2.1.333" {
		t.Fatalf("claude_version values %v", v)
	}
}

// The host reports the agent's mode, version and model (from its turns)
// and its running subagents, in its state and on the status line.
func TestHostReportsTheAgent(t *testing.T) {
	r := startHost(t, streamtest.ConsoleOptions{}, false)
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
		r := startHost(t, streamtest.ConsoleOptions{}, false)
		streamtest.WaitFor(t, "the channel", func() bool { return r.console.Connected(consoleID) })
		r.console.RefuseState(http.StatusForbidden)
		r.console.Forbid(consoleID)
		r.term.wait(t, "web control off", func(m wireMsg) bool { return m.Status != nil && m.Status.WebControl == "off" })
	})
	t.Run("transient", func(t *testing.T) {
		r := startHost(t, streamtest.ConsoleOptions{}, false)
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
		r := startHost(t, streamtest.ConsoleOptions{}, false)
		streamtest.WaitFor(t, "the channel", func() bool { return r.console.Connected(consoleID) })
		r.console.ForbidChannel(true)
		r.console.Forbid(consoleID)
		time.Sleep(2 * time.Second)
		if n := r.console.Connects(consoleID); n > 8 {
			t.Fatalf("%d channel connects in 2s: the forbidden channel is retried in a tight loop", n)
		}
		r.console.ForbidChannel(false)
		streamtest.WaitFor(t, "the channel back", func() bool { return r.console.Connected(consoleID) })
	})
}

// Claude never echoes a slash command as typed: a custom one comes back
// as its expanded prompt, a local one as its reply. Either marks the
// pending command read when Claude takes it in, in order; a prompt still
// pending when its turn ends is read then.
func TestHostSlashPromptsAreRead(t *testing.T) {
	r := startHost(t, streamtest.ConsoleOptions{}, false)
	streamtest.WaitFor(t, "the channel", func() bool { return r.console.Connected(consoleID) })
	reads := func() []string {
		var out []string
		for _, b := range r.console.EventBodies(consoleID, "prompt.read") {
			out = append(out, string(b))
		}
		return out
	}
	hello := r.console.WebPrompt(consoleID, "/hello")
	streamtest.WaitFor(t, "/hello written", func() bool { p, _, _ := r.driver.got(); return len(p) == 1 })
	r.driver.emit(Report{Kind: ReportTurnStart, Version: "2.1.333"})
	r.driver.emit(Report{Kind: ReportRead, Text: "Say hello to the team"})
	want := []string{fmt.Sprintf(`{"seq":%d}`, hello)}
	streamtest.WaitFor(t, "/hello read before its turn ends", func() bool { return slices.Equal(reads(), want) })
	r.driver.emit(Report{Kind: ReportTurnEnd, Reason: TurnCompleted})

	cost := r.console.WebPrompt(consoleID, "/cost")
	streamtest.WaitFor(t, "/cost written", func() bool { p, _, _ := r.driver.got(); return len(p) == 2 })
	r.driver.emit(Report{Kind: ReportTurnStart, Version: "2.1.333"})
	r.driver.emit(Report{Kind: ReportOutput, Text: "Total cost: $0.00"})
	want = append(want, fmt.Sprintf(`{"seq":%d}`, cost))
	streamtest.WaitFor(t, "/cost read on its reply", func() bool { return slices.Equal(reads(), want) })
	r.driver.emit(Report{Kind: ReportTurnEnd, Reason: TurnCompleted})

	quiet := r.console.WebPrompt(consoleID, "/quiet")
	streamtest.WaitFor(t, "/quiet written", func() bool { p, _, _ := r.driver.got(); return len(p) == 3 })
	r.driver.emit(Report{Kind: ReportTurnStart, Version: "2.1.333"})
	r.driver.emit(Report{Kind: ReportTurnEnd, Reason: TurnCompleted})
	want = append(want, fmt.Sprintf(`{"seq":%d}`, quiet))
	streamtest.WaitFor(t, "/quiet read at its turn's end, before turn.end", func() bool {
		got := r.console.HostEvents(consoleID)
		return slices.Equal(reads(), want) && slices.Equal(got[len(got)-2:], []string{"prompt.read", "turn.end"})
	})
}

// An unavailable command is a failure event for the page too, with just
// the command.
func TestHostCommandUnavailableIsSent(t *testing.T) {
	r := startHost(t, streamtest.ConsoleOptions{}, false)
	streamtest.WaitFor(t, "the channel", func() bool { return r.console.Connected(consoleID) })
	r.console.WebPrompt(consoleID, "/help")
	streamtest.WaitFor(t, "/help written", func() bool { p, _, _ := r.driver.got(); return len(p) == 1 })
	r.driver.emit(Report{Kind: ReportTurnStart, Version: "2.1.333"})
	r.driver.emit(Report{Kind: ReportOutput, Text: "/help isn't available in this environment.", Unavailable: true})
	r.term.wait(t, "the terminal's failure", func(m wireMsg) bool {
		return m.Line != nil && m.Line.Text == "/help isn't available here; run it in Claude directly"
	})
	want := `{"kind":"command_unavailable","values":{"command":"/help"}}`
	streamtest.WaitFor(t, "the failure event", func() bool {
		b := r.console.EventBodies(consoleID, "failure")
		return len(b) == 1 && string(b[0]) == want
	})
	r.driver.emit(Report{Kind: ReportTurnEnd, Reason: TurnCompleted})
	if strings.Contains(string(r.console.LastState(consoleID)), "command_unavailable") {
		t.Fatal("an unavailable command became the session's last error")
	}
}

// Two terminals on one session: a prompt typed in one shows in the
// other, and either answers a permission (the first answer wins).
func TestHostTwoTerminalsSeeEachOther(t *testing.T) {
	r := startHost(t, streamtest.ConsoleOptions{}, false)
	b := attachTerm(r.h)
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
	r := startHost(t, streamtest.ConsoleOptions{}, false)
	r.term.wait(t, "the history", func(m wireMsg) bool { return m.Type == msgHistory && m.Ref == "claude:"+consoleID })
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
	r := startHost(t, streamtest.ConsoleOptions{}, false)
	r.term.send(t, wireMsg{Type: msgPrompt, Text: "/exit"})
	if err := <-r.done; err != nil {
		t.Fatal(err)
	}
	r.done <- nil // for the cleanup
	late := attachTerm(r.h)
	late.wait(t, "the end", func(m wireMsg) bool { return m.Type == msgEnded })
}

// A terminal attaching while the session ends hears it ended, even when
// its attach decided the loop ran just before the loop ended and finish
// turned the waiting terminals away.
func TestHostAttachRacingTheEnd(t *testing.T) {
	r := startHost(t, streamtest.ConsoleOptions{}, false)
	ended := make(chan struct{})
	r.h.beforeAttach = func() { <-ended } // the attach found the loop running; it ends now
	late := make(chan *testTerm, 1)
	go func() { late <- attachTerm(r.h) }()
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
	r := startHost(t, streamtest.ConsoleOptions{}, false)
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

// After /clear, every attached terminal is attached to the new session.
func TestHostClearAttachesEveryTerminal(t *testing.T) {
	const next = "9d1e8c70-2a4b-4f6e-8c0d-1e2f3a4b5c6d"
	r := startHost(t, streamtest.ConsoleOptions{}, false)
	attachTerm(r.h)
	streamtest.WaitFor(t, "two terminals", func() bool {
		return strings.Count(strings.Join(r.console.HostEvents(consoleID), " "), "terminal.attached") == 2
	})
	r.driver.emit(Report{Kind: ReportCleared, SessionID: next})
	streamtest.WaitFor(t, "both attached to the new session", func() bool {
		return strings.Count(strings.Join(r.console.HostEvents(next), " "), "terminal.attached") == 2
	})
}

// A terminal that stops reading never holds its writer (nor its
// connection): dropped for a full buffer, its connection closes at once;
// closed by the host, its writer gives up on the queue after termFlush.
func TestTermConnStuckTerminalIsReleased(t *testing.T) {
	flush := termFlush
	termFlush = 100 * time.Millisecond
	t.Cleanup(func() { termFlush = flush })
	stuck := func(t *testing.T, drop func(c *termConn)) {
		t.Helper()
		a, b := net.Pipe() // b is never read: the writer blocks on its first message
		t.Cleanup(func() { _ = b.Close() })
		c := newTermConn(a, 4)
		done := make(chan struct{})
		go func() { defer close(done); c.write() }()
		drop(c)
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("the writer is still blocked on a terminal that stopped reading")
		}
	}
	t.Run("buffer full", func(t *testing.T) {
		stuck(t, func(c *termConn) {
			for range 10 {
				c.send(wireMsg{Type: msgStatus})
			}
		})
	})
	t.Run("closed", func(t *testing.T) {
		stuck(t, func(c *termConn) {
			c.send(wireMsg{Type: msgStatus})
			c.send(wireMsg{Type: msgEnded})
			c.close()
		})
	})
}
