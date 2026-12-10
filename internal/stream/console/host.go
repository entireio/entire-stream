package console

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// hostAPI is the host's calls to entire-api (*livestream.Client).
type hostAPI interface {
	RegisterHost(ctx context.Context, sessionID string, r livestream.HostRegister) (livestream.HostRegistration, error)
	Heartbeat(ctx context.Context, sessionID, hostID string) error
	PostHostState(ctx context.Context, sessionID string, s livestream.HostState) error
	PostHostEvents(ctx context.Context, sessionID, hostID string, evs []livestream.HostEvent) ([]int64, error)
	OpenPermission(ctx context.Context, sessionID, hostID, requestID string, o livestream.PermissionOpen) (string, error)
	ResolvePermission(ctx context.Context, sessionID, hostID, requestID string, r livestream.PermissionResolve) (string, error)
	PollCommands(ctx context.Context, sessionID, hostID string, after int64, hasAfter bool, wait time.Duration) (livestream.HostCommands, error)
}

// hostConfig is one console session's host.
type hostConfig struct {
	Names

	AgentName string // host/state's agent.name ("claude-code")
	// AgentVersion is the agent's version before a turn reports one.
	AgentVersion string
	SessionID    string
	Checkout     string // the session's checkout: claude_exited's path, where it resumes
	HostID       string // this host process's ULID
	Machine      string
	Driver       Driver
	API          hostAPI
	Clock        clock
	// Delay is the wait before retry n of a call (livestream's RetryDelay).
	Delay func(n int, after time.Duration) time.Duration
	// Refuse are the typed commands the console refuses ("/clear"), in
	// lower case, each with the line it answers instead; the agent never
	// gets them, typed in any case.
	Refuse map[string]string
	// PageAllow are the typed slash commands the session's page may send
	// (lower case, with leading "/"); any other slash command from the
	// page is refused (fail-closed), except /exit which ends the session.
	PageAllow []string
	// Log writes a line to the session's status log.
	Log func(string)
	// Registered: the first registration (before the agent started) was
	// accepted; else the queue registers first, retrying until the
	// session's transcript stream opened it.
	Registered bool
}

// keepEntries is how many entries the message list keeps.
const keepEntries = 5000

// The host's timing.
const (
	endQuietBound   = 30 * time.Second // an ended input's prompts that start no turn: the end waits this long for the agent
	noSessionNotice = 2 * time.Minute  // registering this long without the session: say so
	endBound        = 30 * time.Second // the longest an agent's End may take
	drainBound      = 5 * time.Second  // the session's last calls
)

// Where an answer came from, and a decision.
const (
	viaTerminal   = "terminal"
	viaWeb        = "web"
	decisionAllow = "allow"
	decisionDeny  = "deny"
)

// What the host says on the terminals.
const (
	noticeNothingToStop = "Nothing to stop; /exit ends the session."
	noticeAnswered      = "That request was already answered."
	noticeWebControl    = "This session can also be controlled from its page on entire.com."
	noticeWebAnswered   = "Answered on the session's page."
	noticeWebStop       = "The session's page stopped the turn."
	noticeWebEnd        = "Ended from the session's page."
	noticeWebLate       = "The %s from the session's page arrived too late, not applied."
	noticeWebRefused    = "From the page: %s was refused: %s"
	noticeWebAsking     = "From the page: a prompt was refused while a permission request waits for its answer."
	noticeWebExit       = "The session's page sent /exit: ending the session."
	noticePageUntaken   = "The session ended before %s took the page's prompt." // a page prompt shown, cut off by the end
	noticeWebUnasked    = "%s runs this turn in bypassPermissions: the page's prompt was stopped; the page watches only in bypass."
	noticeInterrupted   = "(interrupted)"
	noticeLoginBack     = "Entire login works again."
	noticeOnline        = "Back online with Entire."
	noticeNoSession     = "The session hasn't reached Entire yet; still trying (the session keeps running here)."
	noticeQuietEnd      = "%s started no turn for the last prompts and was quiet for %s: ending the session."
	noticeTooManyAsks   = "Entire already holds too many permission requests waiting for this session: answer %s here; the session's page won't show it."
	noticeLogFull       = "This session's activity on Entire is full: its page no longer shows turns, terminals or permission requests (it still shows the session online, and %s keeps running here)."
	noticeNoPush        = "Entire refused this session's host: your account can't push to this repo; ask its owner for push access. %s keeps running here, but Entire no longer shows it."
	noticeDropped       = "Entire couldn't take this session's activity for a long while: %d of its oldest events (turns, terminals, failures) were dropped; its page misses them."
	noticeSessionGone   = "Entire no longer has this session: %s keeps running here, but Entire no longer shows it. For a session Entire shows, /exit and start a new one with `entire stream %s --console`."
	modeBypass          = "bypassPermissions"
)

// The host's loop events.
type (
	evReport     struct{ r Report }
	evInput      struct{ m wireMsg }
	evTerminals  struct{ delta int }
	evExited     struct{}
	evEnd        struct{ why string }
	evRegistered struct{}
	evRefused    struct {
		what string
		err  error
	}
	evOffline     struct{ down bool }
	evLogin       struct{ expired, noLogin bool }
	evNotice      struct{ text string }
	evQuiet       struct{ kind quietKind } // a quiet wait's clock wait fired (quietDue)
	evRevived     struct{}
	evWriteFailed struct {
		op  agentOp
		err error
	}
	// evCommands is an answer of host/commands/claim with its poll's after.
	evCommands struct {
		after    int64
		hasAfter bool
		c        livestream.HostCommands
	}
	// evPolling is a change of whether the poll of the page's commands
	// works (commandPoller.working).
	evPolling struct{ working bool }
	// evPromptWritten is the return of a page prompt's write to the agent.
	evPromptWritten struct{ seq int64 }
)

// openPermission is a permission request waiting for its answer.
type openPermission struct {
	view PermissionView
	// unsent: entire-api refused to open it (too many pending, or the
	// control log full), or it was never sent: answered here only, its
	// resolve isn't sent either. Set and read on the queue's goroutine.
	unsent atomic.Bool
}

// host runs one console session: its loop owns all the session's state and
// never blocks. Around it: the agent's writer, the ordered call queue, the
// heartbeat, and each terminal's reader and writer on the message list.
type host struct {
	cfg     hostConfig
	ctx     context.Context
	cancel  context.CancelFunc
	ev      chan any
	msgs    *msgList
	calls   *callQueue
	toAgent *fifo[agentOp]
	// registered is set by the queue's register call once it was accepted:
	// a 404 no_live_session then means the session is gone.
	registered  atomic.Bool
	stopBeat    context.CancelFunc
	stopPoll    context.CancelFunc
	page        pageCommands // the page's commands handled
	phase       string
	turnID      string
	interruptBy string
	mode        string
	version     string
	model       string
	// turned: a turn has reported (its mode, or none); polling: the host's
	// poll of the page's commands works now (its last poll had a 200: the
	// page may act only then); controlSaid: the terminals were told the
	// page can control the session (once, the first time webControl is on).
	// turned and polling feed webControl.
	turned, polling, controlSaid bool
	perms                        map[string]*openPermission
	permOrder                    []string
	tasks                        []livestream.HostTask
	subagents                    []livestream.HostSubagent
	terminals                    int
	lastErr                      *livestream.HostFailure
	quiet                        bool // stopped reporting: another host, or a refusal for good
	// termPrompt: a terminal's prompt (not a slash command: one may start
	// no turn) went to the agent and no turn started or ended since: a
	// page prompt waits for it (nextPagePrompt), so it isn't merged into
	// the terminal's turn and credited with it. A failed write clears it.
	termPrompt bool
	// logFull: entire-api's control log of the session is full (413
	// control_log_full): no more control events or permission requests,
	// set on the queue's goroutine; logFullSaid: the terminals were told.
	logFull     atomic.Bool
	logFullSaid bool
	// sentState is the last state queued, as JSON: a state that doesn't
	// change isn't sent again (nil: send the next).
	sentState []byte
	ending    bool
	// endWhenIdle: a terminal's input ended; the session ends as /exit
	// ends it once no turn runs, no permission is open and no prompt
	// waits for its turn (waiting: the prompts sent less the turns
	// started), or, with prompts still waiting (merged into one turn, or
	// a local command that starts none), once the agent reported
	// something since the last prompt and then was quiet for
	// endQuietBound (a slow start, before its first report, isn't
	// quiet). reports counts the agent's reports: the quiet wait armed at
	// one count (quietArmed, the count plus one) ends the session only if
	// none came since, nor a prompt.
	endWhenIdle     bool
	waiting         int
	reports         int
	reportsAtPrompt int
	quietArmed      int
	quietPassed     bool
	// quietWaits are the quiet waits: the ended input's and the current page
	// prompt's, while no turn took it (armCommandQuiet).
	quietWaits [2]quietWait
	finished   bool
	dirty      bool
	exitCode   int
	nEvent     int
	// wg counts the goroutines the host starts (the queue, the writer, the
	// exit watch, the heartbeat, the poller, the end, the quiet waits, the
	// terminals):
	// a test waits on it to see none is left once the session ended.
	wg sync.WaitGroup
}

func newHost(parent context.Context, cfg hostConfig) *host {
	ctx, cancel := context.WithCancel(parent)
	if cfg.Log == nil {
		cfg.Log = func(string) {}
	}
	h := &host{cfg: cfg, ctx: ctx, cancel: cancel, ev: make(chan any, 64), msgs: newMsgList(keepEntries),
		toAgent: newFifo[agentOp](), phase: phaseIdle, perms: map[string]*openPermission{}, dirty: true,
		version: redactCut(cfg.AgentVersion, 128)}
	h.calls = newCallQueue(cfg.Clock, cfg.Delay, h.retryable, livestream.RetryAfterOf,
		func(what string, err error) {
			if isCode(err, livestream.CodeControlLogFull) {
				h.logFull.Store(true) // before the next call goes
			}
			h.post(evRefused{what, err})
		},
		func(n int) {
			h.cfg.Log(fmt.Sprintf("console: %d control events dropped while entire-api didn't take them", n))
			if !h.logFull.Load() { // the log full: noticeLogFull says more
				h.post(evNotice{fmt.Sprintf(noticeDropped, n)})
			}
		})
	h.registered.Store(cfg.Registered)
	return h
}

// post hands m to the loop; it gives up once the host ended.
func (h *host) post(m any) {
	select {
	case h.ev <- m:
	case <-h.ctx.Done():
	}
}

// onReport is the driver's callback.
func (h *host) onReport(r Report) { h.post(evReport{r}) }

// retryable is the queue's classifier: the stream's, and a session not
// open yet while registering.
func (h *host) retryable(err error) bool {
	if !h.registered.Load() && isCode(err, livestream.CodeNoLiveSession) {
		return true
	}
	return livestream.Retryable(err)
}

func isCode(err error, code string) bool {
	he, ok := errors.AsType[*livestream.HostError](err)
	return ok && he.Code == code
}

// start starts the host's goroutines: the call queue (registering first
// unless the first registration was accepted), the agent's writer, the
// exit watch and, once registered, the heartbeat. queueCtx outlives the
// loop: the session's last calls go out after it.
func (h *host) start(queueCtx context.Context) {
	h.wg.Go(func() { h.calls.run(queueCtx) })
	h.wg.Go(h.writeToAgent)
	h.wg.Go(func() {
		select {
		case <-h.cfg.Driver.Done():
			h.post(evExited{})
		case <-h.ctx.Done():
		}
	})
	if h.registered.Load() {
		h.startHeartbeat()
		h.startPoller()
	} else {
		h.queueRegister()
	}
}

// queueRegister registers the host, first in the queue: until the
// session's transcript stream opened it, the server answers 404
// no_live_session, retried quietly (and said after noSessionNotice).
func (h *host) queueRegister() {
	first, noticed := h.cfg.Clock.Now(), false
	reg := h.registration() // built here, on the loop: the call runs on the queue's goroutine
	h.calls.add("register", func(ctx context.Context) error {
		_, err := h.cfg.API.RegisterHost(ctx, h.cfg.SessionID, reg)
		switch {
		case err == nil:
			h.registered.Store(true)
			h.post(evRegistered{})
		case isCode(err, livestream.CodeNoLiveSession) && !noticed && h.cfg.Clock.Now().Sub(first) >= noSessionNotice:
			noticed = true
			h.post(evNotice{noticeNoSession})
		}
		return err
	})
}

func (h *host) registration() livestream.HostRegister {
	return livestream.HostRegister{HostID: h.cfg.HostID, Machine: sentMachine(h.cfg.Machine), Agent: h.agent(), Control: h.control()}
}

// sayControl tells the terminals the page can control the session, once,
// the first time it can: polling works and the mode lets the page act
// (webControl on). Before that (waiting for the mode), in bypass or in a
// mode the page doesn't act in, the page can only End: nothing is said.
func (h *host) sayControl() {
	if !h.controlSaid && h.control().On {
		h.controlSaid = true
		h.notice(noticeWebControl)
	}
}

// control is whether the page may control the session now (webControl).
func (h *host) control() *livestream.HostControl {
	c := webControl(h.polling, h.mode, h.turned)
	return &c
}

func (h *host) agent() *livestream.HostAgent {
	return &livestream.HostAgent{Name: h.cfg.AgentName, Version: h.version, Model: h.model} // redacted and cut as reported
}

func (h *host) startHeartbeat() {
	ctx, stop := context.WithCancel(h.ctx)
	h.stopBeat = stop
	b := &heartbeat{clock: h.cfg.Clock,
		beat:    func(ctx context.Context) error { return h.cfg.API.Heartbeat(ctx, h.cfg.SessionID, h.cfg.HostID) },
		offline: func(down bool) { h.post(evOffline{down}) },
		revived: func() { h.post(evRevived{}) },
		refused: func(err error) { h.post(evRefused{"heartbeat", err}) },
	}
	h.wg.Go(func() { b.run(ctx) })
}

// startPoller starts the command poller (web control): once registered,
// beside the heartbeat; it stops with the host's reporting and when the
// session ends.
func (h *host) startPoller() {
	ctx, stop := context.WithCancel(h.ctx)
	h.stopPoll = stop
	p := &commandPoller{clock: h.cfg.Clock, delay: h.cfg.Delay,
		poll: func(ctx context.Context, after int64, hasAfter bool, wait time.Duration) (livestream.HostCommands, error) {
			return h.cfg.API.PollCommands(ctx, h.cfg.SessionID, h.cfg.HostID, after, hasAfter, wait)
		},
		got:     func(after int64, hasAfter bool, c livestream.HostCommands) { h.post(evCommands{after, hasAfter, c}) },
		working: func(up bool) { h.post(evPolling{up}) },
		refused: func(err error) { h.post(evRefused{"commands", err}) },
		log:     h.cfg.Log,
	}
	h.wg.Go(func() { p.run(ctx) })
}

// run is the loop: it returns the agent's exit status once the session
// ended (0, or the status it failed with).
func (h *host) run() int {
	for !h.finished {
		select {
		case m := <-h.ev:
			h.handle(m)
		case <-h.ctx.Done():
			h.finish()
		}
		h.flushState()
	}
	return h.exitCode
}

func (h *host) handle(m any) {
	defer h.endIfIdle()
	defer h.nextPagePrompt() // before endIfIdle: a page prompt written now waits for its turn
	switch m := m.(type) {
	case evReport:
		h.report(m.r)
	case evInput:
		h.fromTerminal(m.m)
	case evTerminals:
		h.terminalsChanged(m.delta)
	case evExited:
		h.exited()
	case evEnd:
		h.cfg.Log("console: " + m.why + ": ending the session")
		h.end()
	case evRegistered:
		if !h.quiet && !h.ending && h.stopBeat == nil {
			h.startHeartbeat()
			h.startPoller()
		}
	case evRefused:
		h.refused(m.what, m.err)
	case evOffline:
		if m.down {
			h.fail(Failure{Kind: FailOffline}, false)
		} else {
			h.notice(noticeOnline)
			h.resendState()
		}
	case evLogin:
		if m.expired {
			h.fail(Failure{Kind: FailLoginExpired, NoLogin: m.noLogin}, false) // entire-api can't take it: the terminals only
		} else {
			h.notice(noticeLoginBack)
			h.resendState()
		}
	case evNotice:
		h.notice(m.text)
	case evRevived:
		h.resendState() // entire-api may have settled the host offline unseen
	case evQuiet:
		if !h.quietDue(m.kind) {
			return
		}
		if m.kind == quietCommand {
			h.commandQuietPassed()
			return
		}
		h.quietPassed = h.quietPassed || (h.quietArmed == h.reports+1 && h.reports > h.reportsAtPrompt)
	case evWriteFailed:
		h.writeFailed(m.op, m.err)
	case evPolling:
		if h.ending || h.quiet {
			return // the poller was stopped; a report it queued before that turns nothing on
		}
		h.polling, h.dirty = m.working, true // the page may act only while it works (webControl)
		h.sayControl()
	case evCommands:
		h.commands(m.after, m.hasAfter, m.c)
	case evPromptWritten:
		h.promptWritten(m.seq)
	}
}

// fromTerminal is a terminal's message.
func (h *host) fromTerminal(m wireMsg) {
	switch m.Type {
	case msgPrompt:
		h.prompt(strings.TrimSpace(m.Text))
	case msgAnswer:
		h.answer(m.RequestID, m.Allow)
	case msgInterrupt:
		h.interrupt()
	case msgEndWhenIdle:
		h.endWhenIdle = true
	}
}

// endIfIdle ends the session a terminal's ended input asked to end, once
// it is idle: at once when no prompt waits for its turn, else once the
// agent was quiet for endQuietBound.
func (h *host) endIfIdle() {
	if !h.endWhenIdle || h.ending || h.finished || h.phase == phaseActive || len(h.perms) > 0 {
		return
	}
	switch {
	case h.waiting == 0:
		h.end()
	case h.quietPassed:
		h.notice(fmt.Sprintf(noticeQuietEnd, h.cfg.Agent, endQuietBound))
		h.end()
	case h.reports > h.reportsAtPrompt && h.quietArmed != h.reports+1:
		h.quietArmed = h.reports + 1
		h.armQuiet(quietEnd, endQuietBound)
	}
}

// quietKind names one of the host's quiet waits.
type quietKind int

const (
	quietEnd     quietKind = iota // an ended input's (endIfIdle)
	quietCommand                  // a page prompt no turn took yet (armCommandQuiet)
)

// quietWait is a wait for the agent's quiet: due at a time each arm moves
// later, with at most one clock wait pending, however many reports arm it:
// a wait that fires before the due time waits again for the rest.
type quietWait struct {
	due     time.Time
	pending bool
}

// armQuiet makes quiet wait k due d from now, starting its clock wait if
// none is pending. The clock's wait is taken here, on the loop.
func (h *host) armQuiet(k quietKind, d time.Duration) {
	q := &h.quietWaits[k]
	q.due = h.cfg.Clock.Now().Add(d)
	if !q.pending {
		q.pending = true
		h.waitQuiet(k, d)
	}
}

func (h *host) waitQuiet(k quietKind, d time.Duration) {
	fired := h.cfg.Clock.After(d)
	h.wg.Go(func() {
		select {
		case <-fired:
			h.post(evQuiet{k})
		case <-h.ctx.Done():
		}
	})
}

// quietDue is quiet wait k's clock wait fired: whether k is due, else it
// waits again for the rest.
func (h *host) quietDue(k quietKind) bool {
	q := &h.quietWaits[k]
	q.pending = false
	if rest := q.due.Sub(h.cfg.Clock.Now()); rest > 0 {
		q.pending = true
		h.waitQuiet(k, rest)
		return false
	}
	return true
}

// prompt writes text to the agent at once (mid-turn too: it joins the
// running turn) and shows it; /exit (in any case, words after it ignored)
// ends the session, and a command the agent's command refuses is answered
// with its line instead.
func (h *host) prompt(text string) {
	if text == "" || h.ending {
		return
	}
	cmd := typedCommand(text)
	if cmd == cmdExit {
		h.end()
		return
	}
	if line, refused := h.cfg.Refuse[cmd]; refused {
		h.notice(line)
		return
	}
	h.sendPrompt(linePrompt, text, 0)
}

// sendPrompt writes a prompt to the agent: a terminal's (kind linePrompt,
// webSeq 0) at once, mid-turn too, shown now; the page's (linePagePrompt,
// its seq) only from nextPagePrompt, shown once its write returned
// (promptWritten): one cut off by the end was never the agent's.
func (h *host) sendPrompt(kind, text string, webSeq int64) {
	if kind == linePrompt {
		h.msgs.add(wireMsg{Type: msgLine, Line: &Line{Kind: kind, Text: text}})
		h.termPrompt = h.termPrompt || typedCommand(text) == ""
	}
	h.toAgent.push(agentOp{kind: opPrompt, text: text, webSeq: webSeq})
	h.waiting++                                         // a turn of its own may start, even sent mid-turn
	h.reportsAtPrompt, h.quietPassed = h.reports, false // the quiet counts from the agent's next report
}

// interrupt stops the running turn, once.
func (h *host) interrupt() {
	switch {
	case h.phase != phaseActive:
		h.notice(noticeNothingToStop)
	case h.interruptBy == "":
		h.interruptBy = viaTerminal
		h.toAgent.push(agentOp{kind: opInterrupt})
	}
}

// answer resolves an open request from a terminal: the first answer wins.
func (h *host) answer(id string, allow bool) {
	if !h.answerVia(id, allow, viaTerminal) {
		h.notice(noticeAnswered)
	}
}

// answerVia resolves open request id (via: terminal, web) and reports
// whether it was still open. The driver's Answer allows this once: nothing
// the page sends adds a rule.
func (h *host) answerVia(id string, allow bool, via string) bool {
	p, ok := h.perms[id]
	if !ok {
		return false
	}
	decision, outcome := decisionDeny, "denied"
	if allow {
		decision, outcome = decisionAllow, "allowed"
	}
	h.toAgent.push(agentOp{kind: opAnswer, answer: Answer{RequestID: id, Allow: allow}})
	h.closePermission(id, p, outcome, livestream.PermissionResolve{Decision: decision, Via: via})
	return true
}

// closePermission removes an open request, shows its outcome and resolves
// it on entire-api.
func (h *host) closePermission(id string, p *openPermission, outcome string, res livestream.PermissionResolve) {
	delete(h.perms, id)
	h.permOrder = slices.DeleteFunc(h.permOrder, func(x string) bool { return x == id })
	v := p.view
	v.Outcome = outcome
	h.msgs.add(wireMsg{Type: msgPermission, Permission: &v})
	h.callAPI("permission "+id, func(ctx context.Context) error {
		if p.unsent.Load() {
			return nil // entire-api doesn't have it
		}
		_, err := h.cfg.API.ResolvePermission(ctx, h.cfg.SessionID, h.cfg.HostID, id, res)
		return err
	})
}

// expirePermissions expires every open request (why: turn_end,
// session_end).
func (h *host) expirePermissions(why string) {
	for _, id := range slices.Clone(h.permOrder) {
		if p := h.perms[id]; p != nil {
			h.closePermission(id, p, "expired", livestream.PermissionResolve{Expired: why})
		}
	}
}

// terminalsChanged counts the terminals attached and logs each change.
func (h *host) terminalsChanged(delta int) {
	h.terminals += delta
	kind := "terminal.attached"
	if delta < 0 {
		kind = "terminal.detached"
	}
	h.event(kind, map[string]string{})
	h.dirty = true
}

// refused is a call refused for good.
func (h *host) refused(what string, err error) {
	he, _ := errors.AsType[*livestream.HostError](err)
	if h.quiet {
		// Reporting stopped: the terminals were told why, once. The
		// heartbeat, the poller and a call in flight may each be refused
		// the same way after it.
		h.cfg.Log(fmt.Sprintf("console: %s refused after reporting stopped: %v", what, err))
		return
	}
	switch {
	case he != nil && he.Code == livestream.CodeHostSuperseded:
		h.goQuiet(err)
		h.fail(Failure{Kind: FailAlreadyRunning, Superseded: true}, false)
	case he != nil && he.Code == livestream.CodeAlreadyRunning:
		h.goQuiet(err)
		h.fail(Failure{Kind: FailAlreadyRunning, Machine: he.Machine}, false)
	case he != nil && he.Code == livestream.CodeNotOwner:
		h.goQuiet(err)
		h.fail(Failure{Kind: FailLoginExpired, NotOwner: true}, false)
	case he != nil && he.StatusCode == http.StatusForbidden:
		h.goQuiet(err)
		h.notice(fmt.Sprintf(noticeNoPush, h.cfg.Agent))
	case he != nil && he.Code == livestream.CodeNoLiveSession:
		h.goQuiet(err)
		h.notice(fmt.Sprintf(noticeSessionGone, h.cfg.Agent, h.cfg.Program))
	case he != nil && he.Code == livestream.CodeTooManyPermissions:
		h.cfg.Log(fmt.Sprintf("console: %s refused: %v", what, err))
		if p := h.perms[strings.TrimPrefix(what, "permission ")]; p != nil { // else answered already: nothing to say
			h.notice(fmt.Sprintf(noticeTooManyAsks, "the "+p.view.Tool+" request"))
		}
	case he != nil && he.Code == livestream.CodeControlLogFull:
		if !h.logFullSaid {
			h.logFullSaid = true
			h.cfg.Log(fmt.Sprintf("console: %s refused, no more control events or permission requests to Entire: %v", what, err))
			h.notice(fmt.Sprintf(noticeLogFull, h.cfg.Agent))
		}
	default:
		h.cfg.Log(fmt.Sprintf("console: %s refused: %v", what, err))
	}
}

// goQuiet stops reporting: the queue drops what waits, the heartbeat and
// the poll stop, and the page's held prompts are dropped (not reported:
// the queue is stopped); the page may act no more. The agent keeps
// running here.
func (h *host) goQuiet(err error) {
	if h.quiet {
		return
	}
	h.quiet = true
	h.calls.stop()
	if h.stopBeat != nil {
		h.stopBeat()
	}
	if h.stopPoll != nil {
		h.stopPoll()
	}
	h.polling, h.dirty = false, true // nothing the page sends now is taken (webControl)
	h.page.held = nil
	h.cfg.Log(fmt.Sprintf("console: stopped reporting to Entire: %v", err))
}

// end ends the session: the agent ends (bounded), and its exit finishes the
// host.
func (h *host) end() {
	if h.ending {
		return
	}
	h.ending = true
	if h.stopPoll != nil {
		h.stopPoll()
	}
	h.polling, h.dirty = false, true // nothing the page sends now is taken (webControl)
	select {
	case <-h.cfg.Driver.Done():
		h.exited() // it already ended: keep its status, a crash included
		return
	default:
	}
	h.wg.Go(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(h.ctx), endBound)
		defer cancel()
		if err := h.cfg.Driver.End(ctx); err != nil {
			h.post(evNotice{fmt.Sprintf("Ending %s: %v.", h.cfg.Agent, err)})
		}
	})
}

// exited is the agent's exit: by itself it is claude_exited, sent to
// entire-api with the agent's last stderr line kept local.
func (h *host) exited() {
	x := h.cfg.Driver.Exit()
	if !h.ending && h.phase == phaseActive {
		h.turnEnded(TurnFailed) // it died mid-turn
	}
	if !h.ending || (x.Code != 0 && !x.Stopped) {
		detail, _ := redactText(x.LastLine)
		if detail == "" {
			detail = fmt.Sprintf("exit status %d", x.Code)
		}
		h.fail(Failure{Kind: FailAgentExited, Path: h.cfg.Checkout, Detail: cutBytes(detail, 512)}, true)
		h.exitCode = x.Code
	}
	h.finish()
}

// finish ends the session's state: open requests expire, a running turn
// ends, the state says ended, and the terminals hear the end. The caller
// drains the call queue (bounded) once run returned.
func (h *host) finish() {
	if h.finished {
		return
	}
	h.finished = true
	h.expirePermissions("session_end")
	if w := h.page.current; w != nil && w.written && w.turn == "" {
		// shown as the page's, but no turn took it: the server cancels it
		// (session_ended), and the terminal shouldn't read as if it ran
		h.notice(fmt.Sprintf(noticePageUntaken, h.cfg.Agent))
	}
	if h.phase == phaseActive {
		h.turnEnded(TurnInterrupted)
	}
	h.phase = phaseEnded
	h.dirty = true
	h.flushState()
	h.msgs.close(wireMsg{Type: msgEnded, Code: h.exitCode})
	h.cancel()
}

// The agent's writer: prompts, answers and interrupts go to the agent in
// order on a goroutine of their own, so a write the agent doesn't read
// never blocks the loop.
type agentOp struct {
	kind   string
	text   string
	answer Answer
	webSeq int64 // a page prompt's seq (0: the terminal's)
}

const (
	opPrompt    = "prompt"
	opAnswer    = "answer"
	opInterrupt = "interrupt"
)

func (h *host) writeToAgent() {
	for {
		op, ok := h.toAgent.take(h.ctx)
		if !ok {
			return
		}
		var err error
		switch op.kind {
		case opPrompt:
			err = h.cfg.Driver.Prompt(op.text)
		case opAnswer:
			err = h.cfg.Driver.Answer(op.answer)
		case opInterrupt:
			err = h.cfg.Driver.Interrupt()
		}
		switch {
		case err != nil:
			h.post(evWriteFailed{op, err})
		case op.webSeq != 0:
			h.post(evPromptWritten{op.webSeq})
		}
	}
}

func (h *host) writeFailed(op agentOp, err error) {
	switch op.kind {
	case opPrompt:
		if op.webSeq != 0 {
			if !h.ending { // the end closed the agent's input: nothing was lost
				h.msgs.add(wireMsg{Type: msgLine, Line: &Line{Kind: lineFailure, Text: "Not sent to " + h.cfg.Agent + " (from the page): " + op.text}})
			}
			h.promptFailed(op.webSeq)
			return
		}
		h.msgs.add(wireMsg{Type: msgLine, Line: &Line{Kind: lineFailure, Text: "Not sent to " + h.cfg.Agent + ": " + op.text}})
		h.termPrompt = false // it starts no turn
	case opInterrupt:
		h.interruptBy = "" // so the next Ctrl-C tries again
		h.notice("Couldn't stop " + h.cfg.Agent + ": " + err.Error() + ".")
	default:
		h.cfg.Log(fmt.Sprintf("console: %s to %s: %v", op.kind, h.cfg.Program, err))
	}
}
