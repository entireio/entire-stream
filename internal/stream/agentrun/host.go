package agentrun

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// ConsoleConfig is one console session (entire stream <agent> --console).
type ConsoleConfig struct {
	Options // --context

	Project                 *Checkout
	Status                  *Status
	Agent, Product, Program string // "Claude", "Claude Code", "claude"
	AgentName               string // the agent in host/state ("claude-code")
	SessionID               string
	Resume                  bool // continue SessionID (--resume <id>, a restart)
	Driver                  Driver
	// Follow streams session id's transcript until ctx ends or end is
	// closed, as the agent's passive command does.
	Follow func(ctx context.Context, id string, st *LinkStarter, end <-chan struct{}) error
	// SkipsPermissions: the agent's arguments skip permission prompts
	// (--dangerously-skip-permissions, --permission-mode bypassPermissions).
	SkipsPermissions bool
	MinVersion       string        // for the version failure's message
	Failures         AgentFailures // the agent's own failures: their kinds and wording
	// Refuse are the typed commands the console refuses ("/clear"), each
	// with the line it answers instead; the agent never gets them.
	Refuse  map[string]string
	Machine string // this machine's name
	In      io.Reader
	Out     io.Writer
	// Handshake, when set, makes this process the session's host: no
	// terminal of its own; it listens on its socket, registers itself and
	// says ready (or why not) here, then closes it.
	Handshake io.WriteCloser

	hs *handshake
}

// refuse says f, a refusal before the agent starts: on the terminal, or
// in the host's handshake for the command to print.
func (c ConsoleConfig) refuse(f Failure) {
	if c.hs != nil {
		data, err := json.Marshal(f)
		if err == nil {
			c.hs.send(handshakeFailed, string(data))
			return
		}
	}
	PrintFailure(c.Out, f)
}

// Where an answer, prompt or interrupt came from, and an allow.
const (
	viaWeb        = "web"
	viaTerminal   = "terminal"
	decisionAllow = "allow"
)

// The host's phases (host/state's phase; stopped is the terminal's).
const (
	phaseActive  = "active"
	phaseIdle    = "idle"
	phaseStopped = "stopped"
)

// host/state's after: why the host comes online.
const (
	afterRestart   = "restart"
	afterWake      = "wake"
	afterReconnect = "reconnect"
)

// The host's timing; tests shorten them.
var (
	heartbeat     = 15 * time.Second // host/state's period
	networkLong   = 2 * time.Minute  // a drop this long gets the fix
	channelStable = time.Minute      // a channel open this long starts its retries over
	endTimeout    = 30 * time.Second // the longest an agent's End may take when the host's context ended
	writeWait     = 5 * time.Second  // how long an end lets the writes before it reach the agent first
	joinWait      = 5 * time.Second  // how long the host's end waits for its goroutines
)

// What the terminal says while the host channel is down, and after
// networkLong.
const (
	reconnecting     = "Reconnecting to Entire… (your session keeps running here)"
	reconnectingLong = "Still reconnecting: check your connection; nothing is lost, it resumes where it left off"
)

const (
	asleepGap   = 45 * time.Second                                                                                  // a longer gap between ticks: the machine slept (host.online after: wake)
	skipWarning = "Web control is on and permissions are skipped: anything typed on entire.com runs without asking" //nolint:gosec // a warning, not a credential
)

// The host's loop messages.
type (
	evReport struct{ r Report }
	evClient struct {
		c *termConn
		m wireMsg
	}
	evAttach struct{ c *termConn }
	evGone   struct{ c *termConn }
	evWeb    struct {
		id  string // the session whose channel it came on
		cmd livestream.ConsoleCommand
	}
	evWrite struct {
		seq  int64
		text string
	}
	evWriteFailed struct {
		op  agentOp
		err error
	}
	evChannel      struct{ err error } // nil: connected
	evExited       struct{}
	evSignal       struct{ sig os.Signal }
	evLogin        struct{}               // the login works again
	evLoginExpired struct{}               // a call other than the channel's met an expired login
	evAfter        struct{ after string } // a host/state carrying after went out
)

type host struct {
	cfg    ConsoleConfig
	api    atomic.Pointer[livestream.Client] // the console's own client, apart from the transcript's
	id     string
	ctx    context.Context
	cancel context.CancelFunc
	ev     chan any
	g      group // every goroutine the host starts: its end joins them
	web    bool  // web control: on, until the server refuses it

	phase       string // active, idle, stopped
	turnID      string
	interruptBy string
	unread      []int64 // the prompts written, not read yet: their seqs (0 for a terminal's)
	perms       map[string]*PermissionView
	permOrder   []string          // the open requests, oldest first
	permSub     map[string]string // the subagent asking, by open request
	tasks       []BackgroundTask
	subagents   map[string]bool // Agent calls running
	lastErr     *livestream.HostFailure
	warnedSkip  bool
	ending      bool
	over        bool // the session ended with the agent gone already: the loop finishes
	terms       map[*termConn]bool
	msgs        *msgList // what the terminals show
	calls       *callQueue
	webIn       *fifo[livestream.ConsoleCommand] // web prompts, to the deliverer
	toAgent     *fifo[agentOp]                   // prompts, answers and interrupts, to the agent's writer
	hostID      string                           // this host process's ULID: host_id and host/state's hostId
	after       string                           // why the host comes online next: restart, wake, reconnect (host/state's after)
	downSince   time.Time
	warnedLong  bool
	lastTick    time.Time
	stateDirty  bool
	exitCode    int           // the agent's, once it failed: the command's exit status
	loginOut    bool          // the login expired: retried on the call queue until it works again
	channelOut  bool          // a 401 ended the host channel: the login's return opens it again
	onLogin     func()        // the login works again: RunConsole restarts the transcript streams if they stopped
	onTerminals func(n int)   // the terminal count changed (the registry entry's)
	awake       *keepAwake    // no idle sleep while a turn runs
	loopDone    chan struct{} // closed once the loop ended: no terminal attaches any more
	// beforeAttach, when set (tests), runs as a terminal attaches, before
	// it is handed to the loop.
	beforeAttach func()
	attachMu     sync.Mutex // attach's hand-over and finish's turning away
	attachClosed bool       // the loop ended: under attachMu
	// endWhenAlone ends the session when its last terminal leaves: a host
	// in the command's own process (no socket to come back to).
	endWhenAlone bool
	latestState  atomic.Pointer[livestream.HostState] // the last host/state queued, for the forbidden check
	channelWait  func(time.Duration)                  // each wait before the channel opens again (tests)
	// The agent as its turns report it: its mode (raw and readable),
	// version and model, and its running subagents.
	mode, modeLabel, version, model string
	running                         []RunningSubagent
}

func newHost(parent context.Context, cfg ConsoleConfig, api *livestream.Client) *host {
	ctx, stop := context.WithCancel(parent)
	// The call queue outlives the loop's context: finish still sends the
	// session's last events and state; cancel ends both.
	qctx, qstop := context.WithCancel(context.WithoutCancel(parent))
	cancel := func() { stop(); qstop() }
	hostID, err := livestream.NewID()
	if err != nil {
		hostID = fmt.Sprintf("host%d", time.Now().UnixNano())
	}
	if cfg.Out == nil {
		cfg.Out = io.Discard
	}
	h := &host{cfg: cfg, id: cfg.SessionID, ctx: ctx, cancel: cancel, ev: make(chan any, 256), hostID: hostID,
		msgs: newMsgList(keepEntries), phase: phaseIdle, web: true, perms: map[string]*PermissionView{}, permSub: map[string]string{}, subagents: map[string]bool{}, terms: map[*termConn]bool{},
		lastTick: time.Now(), webIn: newFifo[livestream.ConsoleCommand](), toAgent: newFifo[agentOp]()}
	h.loopDone = make(chan struct{})
	h.api.Store(api)
	h.awake = newKeepAwake(cfg.Agent, cfg.Status.Line)
	h.calls = newCallQueue(qctx, &h.g, cfg.Status.Line)
	return h
}

// client is the API client the host calls entire-api with.
func (h *host) client() *livestream.Client { return h.api.Load() }

// onReport is the driver's callback: reports go through the loop.
func (h *host) onReport(r Report) { h.post(evReport{r}) }

func (h *host) post(m any) {
	select {
	case h.ev <- m:
	case <-h.ctx.Done():
	}
}

// run is the loop; it returns when the session ended.
func (h *host) run() error {
	tick := time.NewTicker(heartbeat)
	defer tick.Stop()
	h.g.Go(func() {
		select {
		case <-h.cfg.Driver.Done():
			h.post(evExited{})
		case <-h.ctx.Done():
		}
	})
	h.g.Go(h.writeToAgent)
	h.dirty()
	for {
		select {
		case m := <-h.ev:
			if done := h.handle(m); done || h.over {
				return h.finish()
			}
		case now := <-tick.C:
			h.tick(now)
		case <-h.ctx.Done():
			return h.finish()
		}
		h.flushState()
	}
}

func (h *host) handle(m any) (done bool) {
	switch m := m.(type) {
	case evReport:
		h.report(m.r)
	case evAttach:
		h.welcome(m.c)
	case evGone:
		m.c.close()
		h.detachTerminal(m.c)
	case evClient:
		h.fromTerminal(m.c, m.m)
	case evWeb:
		if m.id == h.id { // not a cleared session's late command
			h.fromWeb(m.cmd)
		}
	case evWrite:
		h.writePrompt(m.text, m.seq)
	case evWriteFailed:
		h.writeFailed(m.op, m.err)
	case evChannel:
		h.channelChanged(m.err)
	case evLoginExpired:
		h.loginExpired()
	case evExited:
		return h.exited()
	case evSignal:
		h.cfg.Status.Printf("console: %v: ending the session", m.sig)
		h.end()
	case evLogin:
		h.loginBack()
	case evAfter:
		if h.after == m.after {
			h.after = ""
		}
	}
	return false
}

// fromTerminal is a terminal's message.
func (h *host) fromTerminal(c *termConn, m wireMsg) {
	switch m.Type {
	case msgPrompt:
		text := strings.TrimSpace(m.Text)
		switch text {
		case "":
		case "/exit":
			h.end()
		default:
			h.writePrompt(text, 0)
		}
	case msgAnswer:
		h.resolve(m.RequestID, m.Allow, m.Reason, viaTerminal)
	case msgInterrupt:
		h.interrupt(viaTerminal, "")
	case msgDetach:
		c.end(&wireMsg{Type: msgDetached})
		h.detachTerminal(c)
	}
}

// fromWeb is a host channel command.
func (h *host) fromWeb(cmd livestream.ConsoleCommand) {
	switch cmd.Kind {
	case "snapshot":
		if !h.web || cmd.Snapshot == nil {
			return
		}
		for _, p := range cmd.Snapshot.Inbox {
			h.deliver(p)
		}
		for _, p := range cmd.Snapshot.Permissions { // answered on the web while we were away
			if p.WebAnswer != nil {
				h.resolve(p.RequestID, p.WebAnswer.Decision == decisionAllow, p.WebAnswer.Reason, viaWeb)
			}
		}
	case msgPrompt:
		if h.web {
			h.deliver(cmd)
		}
	case "interrupt": // interrupt.requested, from the control log (replayed after a reconnect)
		if h.web {
			h.interrupt(viaWeb, cmd.TurnID)
		}
	case "permission.answer":
		if h.web {
			h.resolve(cmd.RequestID, cmd.Decision == decisionAllow, cmd.Reason, viaWeb)
		}
	case "end":
		if h.web {
			h.end()
		}
	}
}

// deliver hands web prompt p to the deliverer (ack, save, write). Once
// the agent stopped it is left in the server's inbox, unacknowledged:
// the next host's snapshot brings it back.
func (h *host) deliver(p livestream.ConsoleCommand) {
	if h.phase == phaseStopped {
		return
	}
	h.webIn.push(p)
}

// writePrompt writes text to the agent at once (mid-turn too: it joins
// the running turn) and shows it; a command the agent's command refuses
// (Refuse) is answered with its line instead.
func (h *host) writePrompt(text string, seq int64) {
	if line, refused := h.cfg.Refuse[commandOf(text)]; refused {
		h.notice(line)
		if seq > 0 { // acked: read, so the page doesn't leave it waiting
			h.event("prompt.read", map[string]int64{"seq": seq})
		}
		return
	}
	h.toAgent.push(agentOp{kind: opPrompt, text: text, seq: seq})
	h.unread = append(h.unread, seq)
	line := Line{Kind: linePrompt, Text: text}
	if seq > 0 {
		line.Via = viaWeb
	} else {
		h.event("prompt.sent", map[string]string{"via": viaTerminal})
	}
	if h.phase == phaseActive {
		line.Note = fmt.Sprintf(midTurnNote, h.cfg.Agent)
	}
	h.msgs.add(wireMsg{Type: msgMessage, Line: &line})
}

func (h *host) report(r Report) {
	switch r.Kind {
	case ReportTurnStart:
		h.mode, h.modeLabel = r.PermissionMode, r.ModeLabel
		if r.Version != "" {
			h.version = r.Version
		}
		if r.Model != "" {
			h.model = r.Model
		}
		if r.PermissionMode == "bypassPermissions" {
			h.warnSkip()
		}
		if h.phase != phaseActive { // a turn it did not start (a background task) counts too
			id, err := livestream.NewID()
			if err != nil {
				id = fmt.Sprintf("turn-%d", time.Now().UnixNano())
			}
			h.phase, h.turnID, h.interruptBy = phaseActive, id, ""
			h.awake.start()
			h.event("turn.start", map[string]string{"turnId": id})
			h.readAll() // the prompts written before it: this turn takes them in
			h.msgs.add(wireMsg{Type: msgTurn, Turn: &TurnView{ID: id, Active: true}})
		}
	case ReportSubagents:
		h.running = r.Subagents
		if h.phase != phaseActive { // a background subagent that ended took its requests with it
			h.expirePermissions("turn_end", h.backgroundAsks)
		}
	case ReportMessage:
		for _, l := range h.lines(r.Message) {
			h.msgs.add(wireMsg{Type: msgMessage, Line: &l})
		}
	case ReportPermission:
		h.permissionAsked(r.Permission)
	case ReportTasks:
		h.tasks = r.Tasks
	case ReportOutput:
		h.msgs.add(wireMsg{Type: msgMessage, Line: &Line{Kind: lineOutput, Text: r.Text}})
	case ReportTurnEnd:
		h.turnEnded(r.Reason)
	case ReportTooOld:
		h.fail(Failure{Kind: h.cfg.Failures.TooOld, Version: r.Version}, true)
		h.end()
	}
	h.dirty()
}

// readAll sends prompt.read for every prompt written and not read yet
// (with its seq, for a web one): a turn's start takes in those written
// before it, its end those written while it ran. The page clears its
// waiting row on it.
func (h *host) readAll() {
	for _, seq := range h.unread {
		body := map[string]int64{}
		if seq > 0 {
			body["seq"] = seq
		}
		h.event("prompt.read", body)
	}
	h.unread = nil
}

func (h *host) turnEnded(reason TurnReason) {
	h.expirePermissions("turn_end", h.backgroundAsks) // a background subagent's outlives the turn
	h.readAll()
	if h.phase == phaseActive {
		body := map[string]string{"turnId": h.turnID, "reason": string(reason)}
		if reason == TurnInterrupted && h.interruptBy != "" {
			body["by"] = h.interruptBy
		}
		h.event("turn.end", body)
		h.msgs.add(wireMsg{Type: msgTurn, Turn: &TurnView{ID: h.turnID, Reason: reason}})
	}
	h.phase, h.turnID, h.interruptBy = phaseIdle, "", ""
	clear(h.subagents)
	h.running = slices.DeleteFunc(h.running, func(s RunningSubagent) bool { return !s.Background }) // a foreground one ends with its turn
	h.awake.stop()
}

func (h *host) interrupt(by, turnID string) {
	if h.phase != phaseActive || (by == viaWeb && turnID != h.turnID) {
		if by == viaTerminal {
			h.notice("Nothing to interrupt; /exit ends the session")
		}
		return // a stale web interrupt: the server answers 409 not_running itself
	}
	h.toAgent.push(agentOp{kind: opInterrupt})
	h.interruptBy = by
	if by == viaWeb {
		h.notice("Interrupted from the web")
	}
}

// seedHistory starts the session's history with a resumed session's
// conversation so far: a user's text is a prompt; the rest as it came.
func (h *host) seedHistory(msgs []Message) {
	for _, m := range msgs {
		if m.Role == roleUser && m.Parent == "" {
			for _, p := range m.Parts {
				if p.Kind == partText && strings.TrimSpace(p.Text) != "" {
					h.msgs.add(wireMsg{Type: msgMessage, Line: &Line{Kind: linePrompt, Text: p.Text}})
				}
			}
			continue
		}
		for _, l := range h.lines(m) {
			h.msgs.add(wireMsg{Type: msgMessage, Line: &l})
		}
	}
}

// lines turns a message into printed lines; tool results are not shown.
func (h *host) lines(m Message) []Line {
	depth := 0
	if m.Parent != "" {
		depth = 1
	}
	var out []Line
	for _, p := range m.Parts {
		switch {
		case p.Kind == partText && m.Role == "assistant" && strings.TrimSpace(p.Text) != "":
			out = append(out, Line{Kind: lineText, Text: p.Text, Depth: depth})
		case p.Kind == partToolUse:
			if p.Tool == "Agent" || p.Tool == "Task" {
				h.subagents[p.ID] = true
			}
			out = append(out, Line{Kind: lineTool, Text: strings.TrimSpace(p.Tool + " " + p.Summary), Depth: depth})
		case p.Kind == partToolResult && h.subagents[p.ID]:
			delete(h.subagents, p.ID)
			out = append(out, Line{Kind: lineTool, Text: "done", Depth: 1})
		}
	}
	return out
}

// commandOf is "/config" of "/config theme=dark".
func commandOf(text string) string {
	cmd, _, _ := strings.Cut(strings.TrimSpace(text), " ")
	return cmd
}

func (h *host) warnSkip() {
	if h.web && !h.warnedSkip {
		h.warnedSkip = true
		h.notice(skipWarning)
	}
}

// failure fills f's common values; a value already set (another
// machine's name) is kept.
func (h *host) failure(f Failure) Failure {
	fill := func(dst *string, v string) {
		if *dst == "" {
			*dst = v
		}
	}
	fill(&f.Agent, h.cfg.Agent)
	fill(&f.Product, h.cfg.Product)
	fill(&f.Program, h.cfg.Program)
	fill(&f.Session, h.id)
	fill(&f.Path, h.cfg.Project.Repo)
	fill(&f.Machine, h.cfg.Machine)
	if f.Kind == h.cfg.Failures.TooOld { // the only failure it means anything for
		fill(&f.MinVersion, h.cfg.MinVersion)
	}
	if f.Explain == nil {
		f.Explain = h.cfg.Failures.Message
	}
	return f
}

func (h *host) notice(text string) {
	h.msgs.add(wireMsg{Type: msgMessage, Line: &Line{Kind: lineNotice, Text: text}})
}

// fail shows f to the terminals and, when logged, sends it to the
// control log and the page's last error.
func (h *host) fail(f Failure, logged bool) {
	f = h.failure(f)
	what, fix := f.Message()
	if what == "" {
		return
	}
	h.msgs.add(wireMsg{Type: msgMessage, Line: &Line{Kind: lineFailure, Text: what, Fix: fix}})
	h.cfg.Status.Printf("console: %s: %s", f.Kind, what)
	if logged {
		values := f.Values()
		h.lastErr = &livestream.HostFailure{Kind: string(f.Kind), Values: values}
		h.event("failure", map[string]any{"kind": f.Kind, "values": values})
		h.dirty()
	}
}

// event appends a control event.
func (h *host) event(kind string, body any) {
	key, err := livestream.NewID()
	if err != nil {
		h.cfg.Status.Printf("console: %s not logged: %v", kind, err)
		return
	}
	data, err := json.Marshal(body)
	if err != nil {
		return
	}
	ev := livestream.ControlEvent{Key: key, Kind: kind, At: time.Now(), Body: data}
	id := h.id
	h.calls.add(kind, func(ctx context.Context) error {
		_, err := h.client().PostControlEvents(ctx, id, []livestream.ControlEvent{ev})
		return err //nolint:wrapcheck // the queue reports it
	})
}

func (h *host) dirty() { h.stateDirty = true }

// flushState posts the state once per loop turn that changed it.
func (h *host) flushState() {
	if !h.stateDirty {
		return
	}
	h.stateDirty = false
	h.postState(h.phase)
	h.msgs.add(wireMsg{Type: msgStatus, Status: h.status()})
}

// postState queues host/state (Appendix A.3), replacing a queued one.
func (h *host) postState(phase string) {
	var turn *string
	if h.turnID != "" {
		id := h.turnID // a copy: the call queue reads it later
		turn = &id
	}
	st := livestream.HostState{HostID: h.hostID, Machine: h.cfg.Machine, Phase: phase, TurnID: turn,
		TerminalsAttached: len(h.terms), BackgroundTasks: []livestream.BackgroundTask{}, SubagentsRunning: max(len(h.subagents), len(h.running)), PermissionMode: h.mode,
		LastError: h.lastErr, After: h.after}
	if h.version != "" || h.model != "" {
		st.Agent = &livestream.AgentInfo{Name: h.cfg.AgentName, Version: h.version, Model: h.model}
	}
	for _, sa := range h.running {
		st.Subagents = append(st.Subagents, livestream.RunningSubagent{ID: sa.ID, Description: sa.Description, Type: sa.Type, ToolUseID: sa.ToolUseID})
	}
	for _, t := range h.tasks {
		st.BackgroundTasks = append(st.BackgroundTasks, livestream.BackgroundTask{ID: t.ID, Command: t.Command})
	}
	// after goes on every state until one carrying it went out (one
	// queued may be replaced before it is sent); the server records it on
	// host.online.
	id, after := h.id, h.after
	h.latestState.Store(&st)
	h.calls.replace("state:"+id, func(ctx context.Context) error {
		err := h.client().PostHostState(ctx, id, st)
		if err == nil && after != "" {
			h.post(evAfter{after})
		}
		return err //nolint:wrapcheck // the queue reports it
	})
}

func (h *host) status() *StatusView {
	web := "on"
	if !h.web {
		web = "off" // the server stopped it
	}
	agent := ""
	if h.version != "" {
		agent = strings.TrimSpace(h.cfg.Product + " " + h.version)
	}
	return &StatusView{Phase: h.phase, Mode: h.modeLabel, Agent: agent, WebControl: web, Tasks: len(h.tasks), Subagents: len(h.subagents)}
}

func (h *host) tick(now time.Time) {
	if gap := now.Sub(h.lastTick); gap > asleepGap+heartbeat {
		h.after = afterWake // the server marked it offline meanwhile; host.online says why it is back
	}
	h.lastTick = now
	if !h.downSince.IsZero() && !h.warnedLong && now.Sub(h.downSince) > networkLong {
		h.warnedLong = true
		h.notice(reconnectingLong)
	}
	h.dirty() // the heartbeat
}

// connect claims the session for this host (its first host/state) and
// opens the host channel, so a refusal is known before the agent starts:
// another host or an entire-api without the console routes (errors), a
// login that expired. A session not open yet (404 no_live_session: its
// first transcript line opens it) has the routes; the channel waits for
// it quietly. On a network failure it waits up to 10 s for the channel's
// first answer.
func (h *host) connect() error {
	h.serve()
	first := livestream.HostState{HostID: h.hostID, Machine: h.cfg.Machine, Phase: phaseIdle, After: h.after}
	h.latestState.Store(&first)
	// The one host/state not sent by the call queue: the claim, before
	// anything else is queued.
	err := h.client().PostHostState(h.ctx, h.id, first)
	re, refused := errors.AsType[*livestream.ReadError](err)
	switch {
	case err == nil:
		return h.connected(nil, true)
	case refused && re.Code == codeNoLiveSession:
		// The session opens with its first transcript line. The channel
		// waits for a host/state to go first (the server learns the
		// host's machine from that, not from the channel): the queue's
		// first call sends the latest, retried until the session is open,
		// then opens the channel. In the queue, it can't land after a
		// newer state.
		id := h.id
		h.calls.add("host state", func(ctx context.Context) error {
			if err := h.client().PostHostState(ctx, id, h.lastState()); err != nil {
				return err //nolint:wrapcheck // the queue reports it
			}
			if h.ctx.Err() == nil {
				h.openChannel(nil)
			}
			return nil
		})
		return h.connected(nil, false)
	case refused && re.StatusCode == http.StatusNotFound && re.Code == "":
		return fmt.Errorf("the console: %w", livestream.ErrConsoleUnsupported) // no console routes
	case errors.Is(err, livestream.ErrUnauthorized):
		h.channelOut = true // opened once the login works again
		return h.connected(err, false)
	}
	if _, other := errors.AsType[*livestream.HostConnectedError](err); other {
		return h.connected(err, false)
	}
	answer := make(chan error, 1) // the network: the channel decides
	h.openChannel(answer)
	select {
	case err := <-answer:
		return h.connected(err, false)
	case <-time.After(10 * time.Second):
		return h.connected(nil, false) // still trying: assume the routes exist
	}
}

// serve starts the deliverer: web prompts are acked, saved, then handed
// to the loop to write, one at a time and off the loop.
func (h *host) serve() {
	acks := ackFunc(func(ctx context.Context, id string, seq int64) error { return h.client().Ack(ctx, id, seq) })
	d := newDeliverer(h.cfg.Project.Repo, h.id, acks, func(seq int64, text string) { h.post(evWrite{seq, text}) }, h.cfg.Status.Line,
		func() { h.post(evLoginExpired{}) })
	h.g.Go(func() {
		for {
			p, ok := h.webIn.take(h.ctx)
			if !ok {
				return
			}
			d.deliver(h.ctx, p)
			h.webIn.done()
		}
	})
}

// agentOp is a write to the agent: a prompt (its web seq, 0 for a
// terminal's), a permission's answer or an interrupt.
type agentOp struct {
	kind   string
	text   string
	seq    int64
	answer Answer
}

const (
	opPrompt    = "prompt"
	opAnswer    = "answer"
	opInterrupt = "interrupt"
)

// writeToAgent writes the loop's agent operations in order, off the loop:
// an agent that stops reading its input never holds the loop, so /exit,
// a signal or the agent's exit still end the session.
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
		if err != nil {
			h.post(evWriteFailed{op, err})
		}
		h.toAgent.done()
	}
}

// writeFailed: the agent didn't take a write (it is exiting, most
// likely: its exit follows).
func (h *host) writeFailed(op agentOp, err error) {
	switch op.kind {
	case opPrompt:
		h.msgs.add(wireMsg{Type: msgMessage, Line: &Line{Kind: lineFailure, Text: "Not written to " + h.cfg.Agent + ": " + op.text}})
		h.cfg.Status.Printf("console: cannot write a prompt to %s: %v", h.cfg.Program, err)
		if i := slices.Index(h.unread, op.seq); i >= 0 { // never read
			h.unread = slices.Delete(h.unread, i, i+1)
		}
	case opAnswer:
		h.cfg.Status.Printf("console: cannot answer %s's permission request: %v", h.cfg.Program, err)
	case opInterrupt:
		h.cfg.Status.Printf("console: cannot interrupt %s: %v", h.cfg.Program, err)
	}
}

// codeNoLiveSession is entire-api's 404 for a session not open yet.
const codeNoLiveSession = "no_live_session"

// openChannel follows the host channel until the host ends, starting it
// again after a 401 (entire login elsewhere fixes it); first, when set,
// gets its first answer.
func (h *host) openChannel(first chan<- error) { h.openChannelFor(h.ctx, h.id, first) }

// openChannelFor is openChannel for session id, until ctx ends.
func (h *host) openChannelFor(ctx context.Context, id string, first chan<- error) {
	var once sync.Once
	answer := func(err error) {
		if first != nil {
			once.Do(func() { first <- err })
		}
	}
	h.g.Go(func() {
		retry := backoff{observe: h.channelWait}
		for {
			opened := time.Now()
			err := h.client().HostChannel(ctx, id, h.hostID, func(cmd livestream.ConsoleCommand) { h.post(evWeb{id, cmd}) },
				func(err error) {
					answer(err)
					h.post(evChannel{err})
				})
			answer(err)
			if err == nil {
				return // the session's channel ended
			}
			if errors.Is(err, livestream.ErrChannelForbidden) && !h.forbiddenConfirmed(ctx, id) {
				// A transient refusal: the channel comes back, after a
				// wait that grows while the channel keeps being refused
				// (host/state allowed, the channel not: no tight loop).
				if time.Since(opened) >= channelStable {
					retry.reset()
				}
				if !retry.wait(ctx) {
					return
				}
				continue
			}
			h.post(evChannel{err}) // a 401 too: the login's retry opens it again
			return
		}
	})
}

// connected applies connect's answer; open says the channel is still to
// be opened.
func (h *host) connected(err error, open bool) error {
	switch {
	case err == nil:
		if open {
			h.openChannel(nil)
		}
	case errors.Is(err, livestream.ErrConsoleUnsupported):
		return fmt.Errorf("the console: %w", err)
	case errors.Is(err, livestream.ErrUnauthorized):
		h.loginExpired()
	default:
		if other, ok := errors.AsType[*livestream.HostConnectedError](err); ok {
			// On this machine with no host of the session running: a host
			// that crashed, which entire-api holds the session for until
			// its heartbeats stop for 45 s.
			stale := other.Machine == h.cfg.Machine && !otherHostRunning(h.id)
			h.cfg.refuse(h.failure(Failure{Kind: FailAlreadyRunning, Machine: other.Machine, Stale: stale}))
			h.cfg.Status.Printf("console: session %s: %v", h.id, err)
			return errRefusedPrinted // the message is out: nothing more to print
		}
		if refusedForGood(err) {
			h.channelRefused(err)
		} // else the network: the channel retries
	}
	return nil
}

func (h *host) channelChanged(err error) {
	other, replaced := errors.AsType[*livestream.HostConnectedError](err)
	switch {
	case err == nil:
		if !h.downSince.IsZero() {
			h.notice("Reconnected to Entire")
			h.after = afterReconnect
		}
		h.downSince, h.warnedLong = time.Time{}, false
	case errors.Is(err, livestream.ErrUnauthorized):
		h.channelOut = h.channelOut || !errors.Is(err, errTranscript401) // the channel's own 401 ended it
		h.loginExpired()
	case replaced: // another host took the session over
		h.fail(Failure{Kind: FailAlreadyRunning, Machine: other.Machine}, false)
		h.web = false
	case errors.Is(err, livestream.ErrChannelForbidden): // confirmed by a host/state's 403
		h.web = false
		h.notice("Web control is off: Entire refused this session's host its access; the session keeps running here")
		h.cfg.Status.Printf("console: the host channel ended: %v", err)
		h.dirty()
	case errors.Is(err, livestream.ErrConsoleUnsupported):
		h.web = false
		h.cfg.Status.Printf("console: the host channel ended: %v", err)
	case refusedForGood(err):
		h.channelRefused(err)
	case h.downSince.IsZero():
		h.downSince = time.Now()
		h.notice(reconnecting)
	}
}

// forbiddenConfirmed checks the channel's forbidden with the latest
// host/state, sent by the call queue (in order with every other): a 403
// confirms the host lost its access (true); a success says it was
// transient (false: reconnect), as does a refusal retrying won't change;
// anything else (a 503, the network) is retried on the queue's backoff
// until one of those, or ctx ends.
func (h *host) forbiddenConfirmed(ctx context.Context, id string) bool {
	answer := make(chan bool, 1)
	h.calls.add("host state", func(cctx context.Context) error {
		err := h.client().PostHostState(cctx, id, h.lastState())
		if re, ok := errors.AsType[*livestream.ReadError](err); ok && re.StatusCode == http.StatusForbidden {
			answer <- true
			return nil
		}
		if err != nil && !refusedCall(err) {
			h.cfg.Status.Printf("console: checking the channel's forbidden: %v", err)
			return err //nolint:wrapcheck // retried
		}
		answer <- false
		return nil
	})
	select {
	case confirmed := <-answer:
		return confirmed
	case <-ctx.Done():
		return false
	}
}

// lastState is the last host/state queued (connect's before any).
func (h *host) lastState() livestream.HostState {
	if latest := h.latestState.Load(); latest != nil {
		return *latest
	}
	return livestream.HostState{HostID: h.hostID, Machine: h.cfg.Machine, Phase: phaseIdle}
}

// refusedForGood is a 4xx on the host channel that retrying won't change
// (HostChannel returns it): a 403, a 400 or 422; not a 408, a 429 or a
// session not open yet (404 no_live_session), which it retries.
func refusedForGood(err error) bool {
	re, ok := errors.AsType[*livestream.ReadError](err)
	return ok && re.StatusCode >= 400 && re.StatusCode < 500 && re.Code != codeNoLiveSession &&
		re.StatusCode != http.StatusRequestTimeout && re.StatusCode != http.StatusTooManyRequests
}

// channelRefused stops web control after the server refused the channel
// for good; the session keeps running here.
func (h *host) channelRefused(err error) {
	h.web = false
	re, _ := errors.AsType[*livestream.ReadError](err) // refusedForGood checked it
	h.notice(fmt.Sprintf("Web control is off: the server refused this session's channel (%d %s); the session keeps running here",
		re.StatusCode, http.StatusText(re.StatusCode)))
	h.cfg.Status.Printf("console: the host channel refused: %v", err)
	h.dirty()
}

func (h *host) loginExpired() {
	if !h.loginOut {
		h.loginOut = true
		h.fail(Failure{Kind: FailLoginExpired}, false) // the API can't take it: shown here only
		// The latest host/state, retried on the queue's backoff (a 401
		// is) until it goes through: the login works again.
		id := h.id
		h.calls.add("host state", func(ctx context.Context) error {
			err := h.client().PostHostState(ctx, id, h.lastState())
			if err == nil {
				h.post(evLogin{})
			}
			return err //nolint:wrapcheck // the queue reports it
		})
	}
}

// loginBack: the login works again. The transcript streams restart if
// they stopped, and the channel, which a 401 ended, opens again.
func (h *host) loginBack() {
	if !h.loginOut {
		return
	}
	h.loginOut = false
	h.notice("Entire login works again; the web can see and control this session")
	if h.onLogin != nil {
		h.g.Go(h.onLogin) // off the loop: it may start a live stream
	}
	if h.channelOut {
		h.channelOut = false
		h.openChannel(nil)
	}
}

// end ends the session: the driver ends the agent (off the loop: it waits
// for reports that come through this loop), once the writes before the
// end reached the agent, or after writeWait if one blocks (the agent's end
// closes its input, which fails the blocked write). With the agent
// stopped already, the session ends at once.
func (h *host) end() {
	if h.ending {
		return
	}
	h.ending = true
	select {
	case <-h.cfg.Driver.Done():
		h.over = true
		return
	default:
	}
	h.g.Go(func() {
		h.toAgent.drained(h.ctx, writeWait)
		_ = h.cfg.Driver.End(h.ctx) //nolint:errcheck // Done follows either way
	})
}

// exited: the agent is gone. A planned end finishes the session; an
// unexpected exit, also one during the end (a non-zero exit the driver
// didn't cause by stopping it), is a failure whose fix resumes it, and
// ends it too.
func (h *host) exited() (done bool) {
	x := h.cfg.Driver.Exit()
	if h.ending && (x.Code == 0 || x.Stopped) {
		return true
	}
	line, _ := RedactLine(x.LastLine)
	if line == "" {
		line = fmt.Sprintf("exit status %d", x.Code)
	}
	h.fail(Failure{Kind: h.cfg.Failures.Exited, LastErrorLine: line}, true)
	if h.phase == phaseActive {
		h.turnEnded(TurnFailed)
	}
	h.expirePermissions("session_end", nil)
	h.phase, h.exitCode = phaseStopped, max(x.Code, 1)
	return true
}

func (h *host) finish() error {
	close(h.loopDone) // an attach waiting on a full h.ev gives up
	h.attachMu.Lock()
	h.attachClosed = true // attaching terminals hear the session ended
	for drained := false; !drained; {
		select {
		case m := <-h.ev:
			if a, ok := m.(evAttach); ok {
				rejectEnded(a.c)
			}
		default:
			drained = true
		}
	}
	h.attachMu.Unlock()
	select {
	case <-h.cfg.Driver.Done():
	default: // the context ended first: the agent must not outlive the host
		ctx, cancel := context.WithTimeout(context.WithoutCancel(h.ctx), endTimeout)
		if err := h.cfg.Driver.End(ctx); err != nil {
			h.cfg.Status.Printf("console: end %s: %v", h.cfg.Program, err)
		}
		cancel()
	}
	h.expirePermissions("session_end", nil)
	if h.phase == phaseActive {
		h.turnEnded(TurnInterrupted)
	}
	h.phase = phaseStopped
	h.awake.stop()
	for range h.terms {
		h.event("terminal.detached", map[string]string{keyMachine: h.cfg.Machine})
	}
	h.postState("ended")
	if !h.calls.drain(5 * time.Second) {
		h.cfg.Status.Printf("console: the session's last calls to Entire did not all go out")
	}
	h.cancel()
	return nil
}

// join waits, once the terminals are closed (closeTerminals), for every
// goroutine the host started, joinWait at most: one still running is
// stuck on a write to an agent that ignored its kill, and is logged.
func (h *host) join() {
	if n := h.g.wait(joinWait); n > 0 {
		h.cfg.Status.Printf("console: %d of the host's goroutines did not end", n)
	}
}
