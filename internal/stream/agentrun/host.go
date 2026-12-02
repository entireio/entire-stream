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
	Resume                  bool // continue SessionID (claude:<id>, a restart)
	Web                     bool // web control; false with --no-web
	Driver                  Driver
	// Follow streams session id's transcript until ctx ends or end is
	// closed, as the agent's passive command does.
	Follow func(ctx context.Context, id string, st *LinkStarter, end <-chan struct{}) error
	// SkipsPermissions: the agent's arguments skip permission prompts
	// (--dangerously-skip-permissions, --permission-mode bypassPermissions).
	SkipsPermissions bool
	MinVersion       string // for the version failure's message
	Update, Install  string // the agent's update and install commands
	Machine          string // this machine's name
	In               io.Reader
	Out              io.Writer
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
	heartbeat   = 15 * time.Second // host/state's period
	networkLong = 2 * time.Minute  // a drop this long gets the fix
	loginRetry  = 15 * time.Second // the channel's retry after a 401

	forbiddenRetry = 250 * time.Millisecond // the first wait after an unconfirmed forbidden; doubles, up to forbiddenMax
	forbiddenMax   = 30 * time.Second
	channelStable  = time.Minute // a channel open this long resets forbiddenRetry's doubling

	notOpenRetry = 2 * time.Second  // the longest wait for a session to open (404 no_live_session)
	endTimeout   = 30 * time.Second // the longest an agent's End may take when the host's context ended
)

const (
	maxHistory  = 2000                                                                                              // lines kept for a terminal that attaches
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
	evChannel struct{ err error } // nil: connected
	evExited  struct{}
	evSignal  struct{ sig os.Signal }
	evEnded   struct{}
)

// written is a prompt written to the agent, waiting for its read.
type written struct {
	seq       int64 // 0 for a terminal's
	text      string
	isCommand bool
}

type host struct {
	cfg     ConsoleConfig
	api     atomic.Pointer[livestream.Client] // replaced after a login recovery (onLogin)
	id      string
	ctx     context.Context
	cancel  context.CancelFunc
	ev      chan any
	console bool // the server has the console routes
	web     bool // web control: console && cfg.Web

	phase       string // active, idle, stopped
	turnID      string
	interruptBy string
	written     []written
	perms       map[string]*PermissionView
	permOrder   []string // the open requests, oldest first
	tasks       []BackgroundTask
	subagents   map[string]bool // Agent calls running
	commands    []SlashCommand
	hidden      []string
	lastErr     *livestream.HostFailure
	warnedSkip  bool
	ending      bool
	terms       map[*termConn]bool
	history     []wireMsg
	calls       *callQueue
	webIn       *promptQueue    // the current session's web prompts, to its deliverer
	chanCtx     context.Context // the current session's channel and deliverer
	chanCancel  context.CancelFunc
	switchTo    func(id string) error // follows the session /clear continued in (RunConsole)
	hostID      string                // this host process's ULID: host_id and host/state's hostId
	after       string                // why the host comes online next: restart, wake, reconnect (host/state's after)
	unavailable map[string]bool       // commands that answered unavailable_headless
	downSince   time.Time
	warnedLong  bool
	lastTick    time.Time
	stateDirty  bool
	exitCode    int           // the agent's, once it failed: the command's exit status
	loginOut    bool          // the login expired; shown once until it works again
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
	justCleared  bool                                 // /clear moved the session; no prompt written since
	latestState  atomic.Pointer[livestream.HostState] // the last host/state queued, for the forbidden check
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
		phase: phaseIdle, perms: map[string]*PermissionView{}, subagents: map[string]bool{}, terms: map[*termConn]bool{},
		lastTick: time.Now(), unavailable: map[string]bool{}}
	h.loopDone = make(chan struct{})
	h.api.Store(api)
	h.awake = newKeepAwake(cfg.Agent, cfg.Status.Line)
	h.calls = newCallQueue(qctx, cfg.Status.Line)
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
	go func() {
		<-h.cfg.Driver.Done()
		h.post(evExited{})
	}()
	h.dirty()
	for {
		select {
		case m := <-h.ev:
			if done := h.handle(m); done {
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
		h.detachTerminal(m.c)
	case evClient:
		h.fromTerminal(m.c, m.m)
	case evWeb:
		if m.id == h.id { // not a cleared session's late command
			h.fromWeb(m.cmd)
		}
	case evWrite:
		h.writePrompt(m.text, m.seq)
	case evChannel:
		h.channelChanged(m.err)
	case evExited:
		return h.exited()
	case evSignal:
		h.cfg.Status.Printf("console: %v: ending the session", m.sig)
		h.end()
	case evEnded:
		return true
	}
	return false
}

// fromTerminal is a terminal's message.
func (h *host) fromTerminal(c *termConn, m wireMsg) {
	switch m.Type {
	case msgPrompt:
		text := strings.TrimSpace(m.Text)
		switch {
		case text == "":
		case text == "/exit":
			h.end()
		case h.isHidden(text):
			h.fail(Failure{Kind: FailCommandUnavailable, Command: commandOf(text)}, false)
		default:
			h.writePrompt(text, 0)
		}
	case msgAnswer:
		h.resolve(m.RequestID, m.Allow, m.Reason, viaTerminal)
	case msgInterrupt:
		h.interrupt(viaTerminal, "")
	case msgDetach:
		c.send(wireMsg{Type: msgDetached})
		c.close()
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
// the running turn) and shows it.
func (h *host) writePrompt(text string, seq int64) {
	if err := h.cfg.Driver.Prompt(text); err != nil {
		what := "Not written to " + h.cfg.Agent + ": " + text
		h.broadcast(wireMsg{Type: msgMessage, Line: &Line{Kind: lineFailure, Text: what}})
		h.cfg.Status.Printf("console: cannot write a prompt to %s: %v", h.cfg.Program, err)
		return
	}
	h.written = append(h.written, written{seq: seq, text: text, isCommand: strings.HasPrefix(text, "/")})
	h.justCleared = false
	line := Line{Kind: linePrompt, Text: text}
	if seq > 0 {
		line.Via = viaWeb
	} else {
		h.event("prompt.sent", map[string]string{"via": viaTerminal})
	}
	if h.phase == phaseActive {
		line.Note = fmt.Sprintf(midTurnNote, h.cfg.Agent)
	}
	h.broadcast(wireMsg{Type: msgMessage, Line: &line})
}

func (h *host) report(r Report) {
	switch r.Kind {
	case ReportTurnStart:
		h.commands, h.hidden = r.Commands, r.Hidden
		h.mode, h.modeLabel = r.PermissionMode, r.ModeLabel
		if r.Version != "" {
			h.version = r.Version
		}
		if r.Model != "" {
			h.model = r.Model
		}
		h.broadcast(wireMsg{Type: msgCommands, Commands: h.commands})
		if r.PermissionMode == "bypassPermissions" {
			h.warnSkip()
		}
		clearsInit := h.justCleared && len(h.written) == 0 // /clear's own init: no turn of the person's
		if h.phase != phaseActive && !clearsInit {         // a turn it did not start (a background task) counts too
			id, err := livestream.NewID()
			if err != nil {
				id = fmt.Sprintf("turn-%d", time.Now().UnixNano())
			}
			h.phase, h.turnID, h.interruptBy = phaseActive, id, ""
			h.awake.start()
			h.event("turn.start", map[string]string{"turnId": id})
			h.broadcast(wireMsg{Type: msgTurn, Turn: &TurnView{ID: id, Active: true}})
		}
	case ReportSubagents:
		h.running = r.Subagents
	case ReportCommands:
		h.commands = r.Commands
		h.broadcast(wireMsg{Type: msgCommands, Commands: h.commands})
	case ReportRead:
		// A prompt comes back as written; a custom command as its
		// expansion, which takes the oldest pending command.
		if i := slices.IndexFunc(h.written, func(w written) bool { return w.text == r.Text }); i >= 0 {
			h.read(i)
		} else {
			h.readCommand()
		}
	case ReportMessage:
		for _, l := range h.lines(r.Message) {
			h.broadcast(wireMsg{Type: msgMessage, Line: &l})
		}
	case ReportPermission:
		h.permissionAsked(r.Permission)
	case ReportTasks:
		h.tasks = r.Tasks
	case ReportOutput:
		h.readCommand() // a local command's reply: Claude took it in
		if r.Unavailable {
			h.unavailable[strings.TrimPrefix(commandOf(r.Text), "/")] = true // available: false from now on
			h.fail(Failure{Kind: FailCommandUnavailable, Command: commandOf(r.Text)}, false)
		} else {
			h.broadcast(wireMsg{Type: msgMessage, Line: &Line{Kind: lineOutput, Text: r.Text}})
		}
	case ReportTurnEnd:
		h.turnEnded(r.Reason)
	case ReportCleared:
		h.cleared(r.SessionID) // Task 18
	case ReportTooOld:
		h.fail(Failure{Kind: FailClaudeVersion, Version: r.Version}, true)
		h.end()
	}
	h.dirty()
}

// read sends prompt.read for the written prompt i (with its seq, for a
// web one) and forgets it.
func (h *host) read(i int) {
	w := h.written[i]
	h.written = slices.Delete(h.written, i, i+1)
	body := map[string]int64{}
	if w.seq > 0 {
		body["seq"] = w.seq
	}
	h.event("prompt.read", body)
}

// readCommand reads the oldest pending slash command, which Claude never
// echoes as written.
func (h *host) readCommand() {
	if i := slices.IndexFunc(h.written, func(w written) bool { return w.isCommand }); i >= 0 {
		h.read(i)
	}
}

// readAll reads every prompt still pending: Claude took them in, whether
// it said so or not.
func (h *host) readAll() {
	for len(h.written) > 0 {
		h.read(0)
	}
}

func (h *host) turnEnded(reason TurnReason) {
	h.expirePermissions("turn_end")
	h.readAll()
	if h.phase == phaseActive {
		body := map[string]string{"turnId": h.turnID, "reason": string(reason)}
		if reason == TurnInterrupted && h.interruptBy != "" {
			body["by"] = h.interruptBy
		}
		h.event("turn.end", body)
		h.broadcast(wireMsg{Type: msgTurn, Turn: &TurnView{ID: h.turnID, Reason: reason}})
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
	if err := h.cfg.Driver.Interrupt(); err != nil {
		h.cfg.Status.Printf("console: cannot interrupt %s: %v", h.cfg.Program, err)
		return
	}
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
					h.broadcast(wireMsg{Type: msgMessage, Line: &Line{Kind: linePrompt, Text: p.Text}})
				}
			}
			continue
		}
		for _, l := range h.lines(m) {
			h.broadcast(wireMsg{Type: msgMessage, Line: &l})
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

func (h *host) isHidden(text string) bool {
	return strings.HasPrefix(text, "/") && slices.Contains(h.hidden, strings.TrimPrefix(commandOf(text), "/"))
}

// commandOf is "/config" of "/config theme=dark" or of "/config isn't
// available in this environment.".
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
	if f.Kind == FailClaudeVersion { // the only failure it means anything for
		fill(&f.MinVersion, h.cfg.MinVersion)
	}
	fill(&f.Update, h.cfg.Update)
	fill(&f.Install, h.cfg.Install)
	return f
}

func (h *host) notice(text string) {
	h.broadcast(wireMsg{Type: msgMessage, Line: &Line{Kind: lineNotice, Text: text}})
}

// fail shows f to the terminals and, when logged, sends it to the
// control log and the page's last error; an unavailable command goes to
// the control log only.
func (h *host) fail(f Failure, logged bool) {
	f = h.failure(f)
	what, fix := f.Message()
	if what == "" {
		return
	}
	h.broadcast(wireMsg{Type: msgMessage, Line: &Line{Kind: lineFailure, Text: what, Fix: fix}})
	h.cfg.Status.Printf("console: %s: %s", f.Kind, what)
	switch {
	case logged && f.Kind.Sent():
		values := f.Values()
		h.lastErr = &livestream.HostFailure{Kind: string(f.Kind), Values: values}
		h.event("failure", map[string]any{"kind": f.Kind, "values": values})
		h.dirty()
	case f.Kind == FailCommandUnavailable: // the page shows it too; it is no error of the session's
		h.event("failure", map[string]any{"kind": f.Kind, "values": map[string]string{"command": f.Command}})
	}
}

// event appends a control event (only with the console routes).
func (h *host) event(kind string, body any) {
	if !h.console {
		return
	}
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
	if !h.stateDirty || !h.console {
		return
	}
	h.stateDirty = false
	h.postState(h.phase)
	h.broadcast(wireMsg{Type: msgStatus, Status: h.status()})
}

// postState queues host/state (Appendix A.3), replacing a queued one.
func (h *host) postState(phase string) {
	var turn *string
	if h.turnID != "" {
		id := h.turnID // a copy: the call queue reads it later
		turn = &id
	}
	st := livestream.HostState{HostID: h.hostID, Machine: h.cfg.Machine, Phase: phase, TurnID: turn, WebControl: h.web,
		TerminalsAttached: len(h.terms), BackgroundTasks: []livestream.BackgroundTask{}, SubagentsRunning: max(len(h.subagents), len(h.running)), PermissionMode: h.mode,
		Commands: []livestream.HostCommand{}, LastError: h.lastErr, After: h.after}
	if h.version != "" || h.model != "" {
		st.Agent = &livestream.AgentInfo{Name: h.cfg.AgentName, Version: h.version, Model: h.model}
	}
	for _, sa := range h.running {
		st.Subagents = append(st.Subagents, livestream.RunningSubagent{ID: sa.ID, Description: sa.Description, Type: sa.Type, ToolUseID: sa.ToolUseID})
	}
	for _, t := range h.tasks {
		st.BackgroundTasks = append(st.BackgroundTasks, livestream.BackgroundTask{ID: t.ID, Command: t.Command})
	}
	for _, c := range h.commands {
		st.Commands = append(st.Commands, livestream.HostCommand{Name: c.Name, Description: c.Description, Available: !h.unavailable[c.Name]})
	}
	for _, name := range h.hidden { // need the agent's own UI: listed, greyed out
		st.Commands = append(st.Commands, livestream.HostCommand{Name: name, Available: false})
	}
	h.after = "" // sent once: it is recorded on host.online
	id := h.id
	h.latestState.Store(&st)
	h.calls.replace("state:"+id, func(ctx context.Context) error { return h.client().PostHostState(ctx, id, st) })
}

func (h *host) status() *StatusView {
	web := "on"
	switch {
	case !h.console:
		web = "unsupported"
	case !h.cfg.Web:
		web = "view-only"
	case !h.web:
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
		h.fail(Failure{Kind: FailNetwork, Long: true}, false)
	}
	h.dirty() // the heartbeat
}

// broadcast sends m to every terminal and keeps it for those that attach
// later (status and commands are sent fresh on attach instead).
func (h *host) broadcast(m wireMsg) {
	if m.Type == msgMessage || m.Type == msgPermission || m.Type == msgTurn {
		h.history = append(h.history, m)
		if len(h.history) > maxHistory {
			h.history = slices.Delete(h.history, 0, len(h.history)-maxHistory)
		}
	}
	for c := range h.terms {
		c.send(m)
	}
}

// connect claims the session for this host (its first host/state) and
// opens the host channel, so a refusal is known before the agent starts:
// another host (an error), an entire-api without the console routes, a
// login that expired. A session not open yet (404 no_live_session: its
// first transcript line opens it) has the routes; the channel waits for
// it quietly. On a network failure it waits up to 10 s for the channel's
// first answer.
func (h *host) connect() error {
	h.serve()
	err := h.client().PostHostState(h.ctx, h.id, livestream.HostState{HostID: h.hostID, Machine: h.cfg.Machine, Phase: phaseIdle,
		WebControl: h.cfg.Web, After: h.after})
	re, refused := errors.AsType[*livestream.ReadError](err)
	switch {
	case err == nil:
		return h.connected(nil, true)
	case refused && re.Code == codeNoLiveSession:
		// The session opens with its first transcript line. The channel
		// waits for a host/state to go first: the server learns the host
		// (its machine) from that, not from the channel.
		ctx, id, st := h.chanCtx, h.id, livestream.HostState{HostID: h.hostID, Machine: h.cfg.Machine, Phase: phaseIdle, WebControl: h.cfg.Web, After: h.after}
		go func() {
			for h.client().PostHostState(ctx, id, st) != nil {
				select {
				case <-ctx.Done():
					return
				case <-time.After(notOpenRetry):
				}
			}
			h.openChannelFor(ctx, id, nil)
		}()
		return h.connected(nil, false)
	case refused && re.StatusCode == http.StatusNotFound && re.Code == "":
		return h.connected(livestream.ErrConsoleUnsupported, false) // no console routes: no channel either
	case errors.Is(err, livestream.ErrUnauthorized):
		h.openChannel(nil)
		return h.connected(err, false)
	}
	if _, other := errors.AsType[*livestream.HostConnectedError](err); other {
		return h.connected(err, false)
	}
	first := make(chan error, 1) // the network: the channel decides
	h.openChannel(first)
	select {
	case err := <-first:
		return h.connected(err, false)
	case <-time.After(10 * time.Second):
		return h.connected(nil, false) // still trying: assume the routes exist
	}
}

// serve starts the current session's deliverer, under a context of its
// own that the session's channel shares (a /clear moves both).
func (h *host) serve() {
	if h.chanCancel != nil {
		h.chanCancel()
	}
	h.chanCtx, h.chanCancel = context.WithCancel(h.ctx)
	h.webIn = &promptQueue{wake: make(chan struct{}, 1)}
	ctx, in := h.chanCtx, h.webIn
	acks := ackFunc(func(ctx context.Context, id string, seq int64) error { return h.client().Ack(ctx, id, seq) })
	d := newDeliverer(h.cfg.Project.Repo, h.id, acks, func(seq int64, text string) { h.post(evWrite{seq, text}) }, h.cfg.Status.Line)
	go func() {
		for {
			p, ok := in.pop(ctx)
			if !ok {
				return
			}
			d.deliver(ctx, p)
		}
	}()
}

// promptQueue hands web prompts from the loop to the deliverer without
// ever blocking the loop: the deliverer may wait long on an ack.
type promptQueue struct {
	mu    sync.Mutex
	items []livestream.ConsoleCommand
	wake  chan struct{}
}

func (q *promptQueue) push(p livestream.ConsoleCommand) {
	q.mu.Lock()
	q.items = append(q.items, p)
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// pop waits for the next prompt; false once ctx ends.
func (q *promptQueue) pop(ctx context.Context) (livestream.ConsoleCommand, bool) {
	for {
		q.mu.Lock()
		if len(q.items) > 0 {
			p := q.items[0]
			q.items = q.items[1:]
			q.mu.Unlock()
			return p, true
		}
		q.mu.Unlock()
		select {
		case <-ctx.Done():
			return livestream.ConsoleCommand{}, false
		case <-q.wake:
		}
	}
}

// codeNoLiveSession is entire-api's 404 for a session not open yet.
const codeNoLiveSession = "no_live_session"

// openChannel follows the host channel until the host ends, starting it
// again after a 401 (entire login elsewhere fixes it); first, when set,
// gets its first answer.
func (h *host) openChannel(first chan<- error) { h.openChannelFor(h.chanCtx, h.id, first) }

// openChannelFor is openChannel for session id, until ctx ends.
func (h *host) openChannelFor(ctx context.Context, id string, first chan<- error) {
	var once sync.Once
	answer := func(err error) {
		if first != nil {
			once.Do(func() { first <- err })
		}
	}
	go func() {
		wait := forbiddenRetry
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
					wait = forbiddenRetry
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(wait):
				}
				wait = min(wait*2, forbiddenMax)
				continue
			}
			h.post(evChannel{err})
			if !errors.Is(err, livestream.ErrUnauthorized) {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(loginRetry):
			}
		}
	}()
}

// connected applies connect's answer; open says the channel is still to
// be opened.
func (h *host) connected(err error, open bool) error {
	switch {
	case err == nil:
		h.console, h.web = true, h.cfg.Web
		if open {
			h.openChannel(nil)
		}
	case errors.Is(err, livestream.ErrConsoleUnsupported):
		if h.cfg.Web {
			h.fail(Failure{Kind: FailOldServer}, false)
		}
	case errors.Is(err, livestream.ErrUnauthorized):
		h.console, h.web = true, h.cfg.Web
		h.loginExpired()
	default:
		if other, ok := errors.AsType[*livestream.HostConnectedError](err); ok {
			// On this machine with no host of the session running: a host
			// that crashed, which entire-api holds the session for until
			// its heartbeats stop for 45 s.
			stale := other.Machine == h.cfg.Machine && !otherHostRunning(h.id)
			h.cfg.refuse(h.failure(Failure{Kind: FailHostConnected, Machine: other.Machine, Stale: stale}))
			h.cfg.Status.Printf("console: session %s: %v", h.id, err)
			return errRefusedPrinted // the message is out: nothing more to print
		}
		h.console, h.web = true, h.cfg.Web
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
		if h.loginOut {
			h.loginOut = false
			h.notice("Entire login works again; the web can see and control this session")
			if h.onLogin != nil {
				h.onLogin()
			}
		} else if !h.downSince.IsZero() {
			h.notice("Reconnected to Entire")
			h.after = afterReconnect
		}
		h.downSince, h.warnedLong = time.Time{}, false
	case errors.Is(err, livestream.ErrUnauthorized):
		h.loginExpired()
	case replaced: // another host took the session over
		h.fail(Failure{Kind: FailHostConnected, Machine: other.Machine}, false)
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
	case h.downSince.IsZero() && h.console:
		h.downSince = time.Now()
		h.fail(Failure{Kind: FailNetwork}, false)
	}
}

// forbiddenConfirmed checks the channel's forbidden with a fresh
// host/state: a 403 confirms the host lost its access (true); a success
// says it was transient (false: reconnect); anything else (a 503, the
// network) is retried with backoff until one of those, or ctx ends.
func (h *host) forbiddenConfirmed(ctx context.Context, id string) bool {
	for wait := 250 * time.Millisecond; ; wait = min(wait*2, 30*time.Second) {
		st := livestream.HostState{HostID: h.hostID, Machine: h.cfg.Machine, Phase: phaseIdle, WebControl: h.cfg.Web}
		if latest := h.latestState.Load(); latest != nil {
			st = *latest
		}
		err := h.client().PostHostState(ctx, id, st)
		if err == nil {
			return false
		}
		if re, ok := errors.AsType[*livestream.ReadError](err); ok && re.StatusCode == http.StatusForbidden {
			return true
		}
		h.cfg.Status.Printf("console: checking the channel's forbidden: %v", err)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(wait):
		}
	}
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
	}
}

// end ends the session: the driver ends the agent (in its own goroutine:
// it waits for reports that come through this loop). With the agent
// stopped already, the session ends at once.
func (h *host) end() {
	if h.ending {
		return
	}
	h.ending = true
	select {
	case <-h.cfg.Driver.Done():
		go h.post(evEnded{})
		return
	default:
	}
	go func() { _ = h.cfg.Driver.End(h.ctx) }() //nolint:errcheck // Done follows either way
}

// exited: the agent is gone. A planned end finishes the session; an
// unexpected exit is a failure, whose fix resumes it, and ends it too.
func (h *host) exited() (done bool) {
	if h.ending {
		return true
	}
	x := h.cfg.Driver.Exit()
	line, _ := RedactLine(x.LastLine)
	if line == "" {
		line = fmt.Sprintf("exit status %d", x.Code)
	}
	h.fail(Failure{Kind: FailClaudeExited, LastErrorLine: line}, true)
	if h.phase == phaseActive {
		h.turnEnded(TurnFailed)
	}
	h.expirePermissions("session_end")
	h.phase, h.exitCode = phaseStopped, max(x.Code, 1)
	return true
}

// closeTerminals tells every terminal the session ended (with the
// agent's exit status) and closes them: once the transcript is finished,
// so a terminal's /exit returns after the session's last event went.
// It waits, within termFlush, for their writers to send it: the host's
// process exits next, and a terminal that sees its connection close
// without "ended" reports the session ended unexpectedly.
// The loop has ended: no other goroutine uses h.terms.
func (h *host) closeTerminals() {
	for c := range h.terms {
		c.send(wireMsg{Type: msgEnded, Code: h.exitCode})
		c.close()
	}
	timeout := time.NewTimer(termFlush)
	defer timeout.Stop()
	for c := range h.terms {
		select {
		case <-c.flushed:
		case <-timeout.C:
			return // the writers give up by themselves (their write deadline)
		}
	}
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
	h.expirePermissions("session_end")
	if h.phase == phaseActive {
		h.turnEnded(TurnInterrupted)
	}
	h.phase = phaseStopped
	h.awake.stop()
	for range h.terms {
		h.event("terminal.detached", map[string]string{keyMachine: h.cfg.Machine})
	}
	if h.console {
		h.postState("ended")
	}
	h.calls.drain(5 * time.Second)
	h.cancel()
	return nil
}

// cleared follows /clear: Claude continues as session next in the same
// process. The old session's stream closes, its control log gets
// session.cleared, and the host, its channel, its deliverer and its
// console state move to next.
func (h *host) cleared(next string) {
	if next == "" || next == h.id {
		return
	}
	h.readAll() // /clear among them, in the old session
	h.event("session.cleared", map[string]string{"nextSessionId": next})
	h.expirePermissions("session_end")
	if h.phase == phaseActive {
		h.turnEnded(TurnCompleted)
	}
	if h.console {
		h.postState("ended") // the old session's last state
	}
	old := h.id
	if h.switchTo != nil {
		if err := h.switchTo(next); err != nil {
			h.cfg.Status.Printf("console: follow the cleared session's next %s: %v", next, err)
		}
	}
	h.id = next
	h.written = nil
	if err := updateConsoleState(h.cfg.Project.Repo, next, func(st *consoleState) {
		st.PID, st.Machine, st.Running, st.NoWeb = os.Getpid(), h.cfg.Machine, true, !h.cfg.Web
	}); err != nil {
		h.cfg.Status.Printf("console: %v", err)
	}
	if err := updateConsoleState(h.cfg.Project.Repo, old, func(st *consoleState) { st.Running = false }); err != nil {
		h.cfg.Status.Printf("console: %v", err)
	}
	h.cfg.Status.Printf("console: session %s cleared; continued as %s", old, next)
	h.justCleared = true // Claude's init for the new session is no turn of the person's
	if h.console {
		h.serve()
		h.after = afterReconnect // the same host goes on, under the new session
		h.openChannel(nil)
	}
	for range h.terms { // the new session's terminals
		h.event("terminal.attached", map[string]string{keyMachine: h.cfg.Machine})
	}
	h.notice("Cleared · continued in a new session (" + next + ")")
	h.dirty()
}
