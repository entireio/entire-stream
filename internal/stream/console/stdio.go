package console

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

var validRequestID = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,256}$`)

// maxCommandAgeMS is the oldest Stop or Allow/Deny command (by the server's
// clock) the bridge will apply. Older commands are reported expired
// (livestream.EventCommandExpired) and dropped.
const maxCommandAgeMS int64 = 30_000

const (
	statusFailed       = "failed"
	expiredTurnEnd     = "turn_end"
	permissionAsk      = "permission.ask"
	permissionResolved = "permission.resolved"
	permModeBypass     = "bypassPermissions"
	decisionAllow      = "allow"
	decisionDeny       = "deny"
)

// Controls describes the plugin's supported operations. Remote tool
// decisions require explicit opt-in.
type Controls struct {
	AllowedSlashCommands []string
	NoCommandArgs        bool // query-only adapters must never receive command arguments
	DisableStop          bool // adapter cannot interrupt a specific turn
	RemoteDecisions      bool
}

// StdioConfig binds RunStdio to one session and its private NDJSON pipes.
// The caller owns transcript following and supplies the allowed commands.
type StdioConfig struct {
	Controls

	Client         *livestream.Client
	SessionID      string
	AgentName      string
	AgentVersion   string
	Machine        string
	ViewerURL      string
	Finish         func() // Flush and close the transcript on explicit End only.
	PermissionMode string
	Report         func(string)
}

// Keep the command shape, never the prompt text or arguments.
type submission struct {
	turnID  string // reserved by the bridge for plugins that bind turns before submission
	command string
	hasArgs bool
}

func pageCommand(text string, allowed []string) (submission, bool) {
	trimmed := strings.TrimSpace(text)
	// Never let a page select a terminal's shell input mode.
	if strings.HasPrefix(trimmed, "!") {
		return submission{}, false
	}
	if !strings.HasPrefix(trimmed, "/") {
		return submission{}, true
	}
	cmd, _, args := strings.Cut(trimmed, " ")
	cmd = strings.ToLower(cmd)
	return submission{command: cmd, hasArgs: args}, slices.Contains(allowed, cmd)
}

type stdioInMsg struct {
	BindPromptTurns  bool            `json:"bind_prompt_turns,omitempty"`
	CommandResult    json.RawMessage `json:"command_result,omitempty"`
	SummaryTruncated bool            `json:"summary_truncated,omitempty"`
	Kind             string          `json:"kind"`
	TurnID           string          `json:"turn_id,omitempty"`
	PermissionMode   string          `json:"permission_mode,omitempty"`
	Reason           string          `json:"reason,omitempty"`
	RequestID        string          `json:"request_id,omitempty"`
	Tool             string          `json:"tool,omitempty"`
	Summary          string          `json:"summary,omitempty"`
	State            string          `json:"state,omitempty"`
	Decision         string          `json:"decision,omitempty"`
	AnsweredVia      string          `json:"answered_via,omitempty"`
	Expired          string          `json:"expired,omitempty"`
	Seq              int64           `json:"seq,omitempty"`
	Why              string          `json:"why,omitempty"`
}

type stdioOutMsg struct {
	ExpiresAtMS int64  `json:"expires_at_ms,omitempty"`
	Kind        string `json:"kind"`
	SessionID   string `json:"session_id,omitempty"`
	HostID      string `json:"host_id,omitempty"`
	URL         string `json:"url,omitempty"`
	Web         bool   `json:"web,omitempty"`
	Seq         int64  `json:"seq,omitempty"`
	Text        string `json:"text,omitempty"`
	TurnID      string `json:"turn_id,omitempty"`
	RequestID   string `json:"request_id,omitempty"`
	Decision    string `json:"decision,omitempty"`
}

type stdioBridge struct {
	cfg       StdioConfig
	hostID    string
	agentInfo *livestream.HostAgent
	report    func(string)
	out       chan []byte
	done      <-chan struct{}
	queue     *callQueue
	cancel    context.CancelFunc

	finishOnce      sync.Once
	stateMu         sync.Mutex
	phase           string
	turnID          *string
	permMode        string
	eventSeq        int64
	sentPrompt      map[int64]bool
	pendingPrompts  map[int64]submission
	bindPromptTurns bool
	webPrompt       int64 // nonzero only after a pending web prompt was read by this turn
	waitingStops    map[int64]pendingStop
	openPerms       map[string]bool
}

var hostCode = regexp.MustCompile(`^[a-z0-9_]{1,64}$`)

// Only expose a bounded machine code in diagnostics. Problem details may
// echo user input or contain newlines, and the caller logs these messages.
func hostDiagnostic(err error) error {
	he, ok := errors.AsType[*livestream.HostError](err)
	if !ok {
		return err
	}
	safe := &livestream.HostError{StatusCode: he.StatusCode, RetryAfter: he.RetryAfter}
	if hostCode.MatchString(he.Code) {
		safe.Code = he.Code
	}
	return safe
}

func hostRetryAfter(err error) time.Duration {
	if he, ok := errors.AsType[*livestream.HostError](err); ok {
		return he.RetryAfter
	}
	return 0
}

// registerHostWithWait reuses the host ID across transient failures and
// the race with the follower's first batch creating the live session.
func registerHostWithWait(ctx context.Context, client *livestream.Client, sessionID string, req livestream.HostRegister) (livestream.HostRegistration, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	deadline, _ := ctx.Deadline()
	defer cancel()
	for attempt := 1; ; attempt++ {
		reg, err := client.RegisterHost(ctx, sessionID, req)
		if err == nil {
			return reg, nil
		}
		he, ok := errors.AsType[*livestream.HostError](err)
		delay := 250 * time.Millisecond
		if !ok || he.Code != livestream.CodeNoLiveSession {
			if !livestream.Retryable(err) || ctx.Err() != nil {
				return livestream.HostRegistration{}, fmt.Errorf("register host: %w", err)
			}
			delay = client.RetryDelay(attempt, hostRetryAfter(err))
			if delay >= time.Until(deadline) {
				return livestream.HostRegistration{}, fmt.Errorf("host retry outside registration budget: %w", context.DeadlineExceeded)
			}
		}
		select {
		case <-ctx.Done():
			return livestream.HostRegistration{}, fmt.Errorf("register host cancelled: %w", ctx.Err())
		case <-time.After(delay):
		}
	}
}

type wallClock struct{}

func (wallClock) Now() time.Time                         { return time.Now() }
func (wallClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

// followWithoutControl keeps the plugin pipe as the lifetime of the original
// attach. No host was confirmed, so do not poll commands or accept controls.
func followWithoutControl(ctx context.Context, cfg StdioConfig, in io.Reader, out io.Writer, report func(string)) error {
	report("Console unavailable. Streaming the transcript without web controls.")
	written := make(chan error, 1)
	go func() {
		err := json.NewEncoder(out).Encode(stdioOutMsg{Kind: "console.unavailable", SessionID: cfg.SessionID, URL: cfg.ViewerURL})
		written <- err
	}()
	select {
	case err := <-written:
		if err != nil {
			return fmt.Errorf("report console unavailable: %w", err)
		}
	case <-ctx.Done():
		return nil
	case <-time.After(time.Second):
		return errors.New("console unavailable notice did not drain")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	readStdin(ctx, in, report, func(msg stdioInMsg) {
		if msg.Kind == "session.end" {
			if cfg.Finish != nil {
				cfg.Finish()
			}
			cancel()
		}
	})
	return nil
}

// RunStdio connects a native agent plugin (speaking NDJSON on in/out) to
// entire-api's /api/v1 console host routes. It returns promptly when in
// reaches EOF, the plugin sends session.end, the page sends End, another host
// supersedes this one, or ctx is cancelled.
func RunStdio(ctx context.Context, cfg StdioConfig, in io.Reader, out io.Writer) error {
	if cfg.Client == nil || cfg.SessionID == "" {
		return errors.New("console stdio: client and session id are required")
	}
	machine := cfg.Machine
	if machine == "" {
		if h, err := os.Hostname(); err == nil {
			machine = h
		}
	}
	if machine == "" {
		machine = "local"
	}
	report := cfg.Report
	if report == nil {
		report = func(string) {}
	}
	hostID, err := livestream.NewID()
	if err != nil {
		return fmt.Errorf("console host id: %w", err)
	}
	initMode := cfg.PermissionMode
	initCtrl := controlForMode(initMode)

	agentInfo := &livestream.HostAgent{Name: cfg.AgentName, Version: cfg.AgentVersion,
		Capabilities: &livestream.HostCapabilities{Prompt: true, Stop: !cfg.DisableStop, Decision: cfg.RemoteDecisions, End: true, Commands: cfg.AllowedSlashCommands},
	}
	reg, err := registerHostWithWait(ctx, cfg.Client, cfg.SessionID, livestream.HostRegister{
		HostID:  hostID,
		Machine: machine,
		Agent:   agentInfo,
		Control: initCtrl,
	})
	if err != nil {
		// A missing route is safe to fall back from. Keep explicit access and ownership refusals fatal.
		if ctx.Err() == nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, livestream.ErrConsoleUnsupported)) {
			return followWithoutControl(ctx, cfg, in, out, report)
		}
		return fmt.Errorf("register console stdio host: %w", hostDiagnostic(err))
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var q *callQueue
	q = newCallQueue(
		wallClock{},
		cfg.Client.RetryDelay,
		livestream.Retryable,
		hostRetryAfter,
		func(what string, callErr error) {
			report("console " + what + ": " + hostDiagnostic(callErr).Error())
			if he, ok := errors.AsType[*livestream.HostError](callErr); ok && he.Code == livestream.CodeHostSuperseded {
				q.stop()
				cancel()
			}
		},
		func(n int) {
			report(fmt.Sprintf("console dropped %d queued control events during outage", n))
		},
	)

	overflow := make(chan struct{})
	q.overflow = func() { close(overflow); cancel() }
	b := &stdioBridge{
		cfg:            cfg,
		hostID:         hostID,
		agentInfo:      agentInfo,
		report:         report,
		out:            make(chan []byte, 16),
		done:           runCtx.Done(),
		queue:          q,
		cancel:         cancel,
		phase:          "idle",
		permMode:       initMode,
		pendingPrompts: make(map[int64]submission),
		waitingStops:   make(map[int64]pendingStop),
		openPerms:      make(map[string]bool),
	}

	queueCtx, queueCancel := context.WithCancel(context.Background())
	var queueWG sync.WaitGroup
	queueWG.Add(1)
	go func() {
		defer queueWG.Done()
		q.run(queueCtx)
	}()

	// A plugin can stop reading even before ready. Only this goroutine
	// may block on its pipe, and the queue bounds outstanding output.
	flushed := make(chan error, 1)
	go func() {
		for data := range b.out {
			if _, err := out.Write(data); err != nil {
				flushed <- err
				cancel()
				return
			}
		}
		flushed <- nil
	}()

	b.enqueueState()
	b.writeOut(stdioOutMsg{
		Kind:      "ready",
		SessionID: cfg.SessionID,
		HostID:    hostID,
		URL:       cfg.ViewerURL,
		Web:       reg.Web,
	})

	var pollErr error
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		b.heartbeatLoop(runCtx)
	}()
	go func() {
		defer wg.Done()
		pollErr = b.pollLoop(runCtx)
	}()

	readStdin(runCtx, in, report, b.handleInMsg)
	cancel()
	wg.Wait()
	close(b.out)

	b.stateMu.Lock()
	for seq, stop := range b.waitingStops {
		stop.timer.Stop()
		delete(b.waitingStops, seq)
	}
	b.phase = "ended"
	b.turnID = nil
	unresolved := b.openPerms
	b.openPerms = nil
	b.stateMu.Unlock()
	for reqID := range unresolved {
		b.enqueueResolution(reqID, livestream.PermissionResolve{Expired: "session_end"})
	}
	b.enqueueState()
	q.drain(3 * time.Second)
	q.stop()
	queueCancel()
	queueWG.Wait()
	select {
	case <-overflow:
		return errors.New("console outbound queue full; disconnecting because delivery cannot be confirmed")
	default:
	}
	// Give cmd.finish a chance to reach a responsive plugin.
	select {
	case err := <-flushed:
		if err != nil {
			return fmt.Errorf("console stdio write: %w", err)
		}
		return pollErr
	case <-time.After(time.Second):
		return errors.New("console stdio output did not drain")
	}
}

func (b *stdioBridge) writeOut(m stdioOutMsg) {
	data, err := json.Marshal(m)
	if err != nil {
		return
	}
	select {
	case b.out <- append(data, '\n'):
	case <-b.done:
	case <-time.After(time.Second):
		b.report("console stdio output stalled")
		b.cancel()
	}
}

// entire-api scopes keys by host ID, so counters restart on reattach.
func (b *stdioBridge) nextEventKey(prefix string) string {
	b.stateMu.Lock()
	b.eventSeq++
	n := b.eventSeq
	b.stateMu.Unlock()
	return fmt.Sprintf("%s%d", prefix, n)
}

// Registration reports the initial mode only. Later reports can enable or
// revoke control without registering a new host.
func controlForMode(mode string) *livestream.HostControl {
	switch mode {
	case "default", "auto", "acceptEdits", "plan":
		return &livestream.HostControl{On: true}
	case "":
		return &livestream.HostControl{Reason: livestream.ControlWaitingForMode}
	case permModeBypass:
		return &livestream.HostControl{Reason: livestream.ControlBypass}
	default:
		return &livestream.HostControl{Reason: livestream.ControlUnknownMode}
	}
}

func (b *stdioBridge) enqueueState() {
	b.stateMu.Lock()
	var turnCopy *string
	if b.turnID != nil {
		s := *b.turnID
		turnCopy = &s
	}
	st := livestream.HostState{
		HostID:            b.hostID,
		Phase:             b.phase,
		TurnID:            turnCopy,
		PermissionMode:    b.permMode,
		TerminalsAttached: 1,
		Agent:             b.agentInfo,
		Control:           controlForMode(b.permMode),
	}
	b.stateMu.Unlock()
	b.queue.replaceState(func(ctx context.Context) error {
		return b.cfg.Client.PostHostState(ctx, b.cfg.SessionID, st)
	})
}

func (b *stdioBridge) enqueueEvent(key, kind string, body any) {
	raw, err := json.Marshal(body)
	if err != nil {
		return
	}
	ev := livestream.HostEvent{
		Key:  key,
		Kind: kind,
		Body: raw,
		At:   time.Now().UTC(),
	}
	add := b.queue.add
	if kind == "turn.start" || kind == "turn.end" {
		add = b.queue.addEvent
	}
	add("event "+kind, func(ctx context.Context) error {
		if _, err := b.cfg.Client.PostHostEvents(ctx, b.cfg.SessionID, b.hostID, []livestream.HostEvent{ev}); err != nil {
			return fmt.Errorf("post host event %s: %w", kind, err)
		}
		return nil
	})
}

func (b *stdioBridge) heartbeatLoop(ctx context.Context) {
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := b.cfg.Client.Heartbeat(ctx, b.cfg.SessionID, b.hostID); err != nil && ctx.Err() == nil {
				b.report("console heartbeat: " + hostDiagnostic(err).Error())
				if he, ok := errors.AsType[*livestream.HostError](err); ok && he.Code == livestream.CodeHostSuperseded {
					b.queue.stop()
					b.cancel()
					return
				}
			}
		}
	}
}

func (b *stdioBridge) pollLoop(ctx context.Context) error {
	delay := 2 * time.Second
	var cursor int64
	var hasAfter bool
	var invalidCursorStreak int
	for ctx.Err() == nil {
		res, err := b.cfg.Client.PollCommands(ctx, b.cfg.SessionID, b.hostID, cursor, hasAfter, 15*time.Second)
		select {
		case <-ctx.Done():
			return nil
		default:
		}
		if err != nil {
			if he, ok := errors.AsType[*livestream.HostError](err); ok {
				if he.Code == livestream.CodeInvalidCursor {
					hasAfter = false
					cursor = 0
					invalidCursorStreak++
					if invalidCursorStreak > 1 {
						b.report("console poll: repeated invalid_cursor; backing off")
						select {
						case <-ctx.Done():
							return nil
						case <-time.After(2 * time.Second):
						}
					}
					continue
				}
				if he.Code == livestream.CodeHostSuperseded {
					b.queue.stop()
					b.cancel()
					return nil
				}
			}
			if !livestream.Retryable(err) {
				b.cancel()
				return fmt.Errorf("console poll: %w", hostDiagnostic(err))
			}
			b.report("console poll: " + hostDiagnostic(err).Error())
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(delay):
				delay = min(time.Minute, delay*2)
			}
			continue
		}
		invalidCursorStreak = 0
		delay = 2 * time.Second
		cursor = res.Cursor
		hasAfter = true
		b.handleClaimed(res.Claimed)
		if b.handleCommands(res.Commands) {
			return nil
		}
	}
	return nil
}

func (b *stdioBridge) handleClaimed(claimed []livestream.HostPrompt) {
	// Each successful poll lists ALL unreported claims for this host.
	// Retain deduplication only while the API can still repeat the claim.
	previous := b.sentPrompt
	b.sentPrompt = make(map[int64]bool, len(claimed))
	for _, p := range claimed {
		already := previous[p.Seq] || b.sentPrompt[p.Seq]
		b.sentPrompt[p.Seq] = true
		if already {
			continue
		}
		frame, why := b.reservePrompt(p)
		if why != "" {
			b.cancelPrompt(p.Seq, why)
		} else if frame.Kind != "" {
			b.writeOut(frame)
		}
	}
}

// Check permission and reserve the claim under the same lock. A repeated
// pending claim needs neither a new frame nor a cancellation. Keep pipe and
// event queue operations outside the critical section.
func (b *stdioBridge) reservePrompt(p livestream.HostPrompt) (stdioOutMsg, string) {
	b.stateMu.Lock()
	defer b.stateMu.Unlock()
	if _, pending := b.pendingPrompts[p.Seq]; pending && b.bindPromptTurns {
		return stdioOutMsg{}, ""
	}
	if p.AgeMS < 0 || p.AgeMS >= maxCommandAgeMS {
		return stdioOutMsg{}, livestream.PromptRefused
	}
	if b.permMode == permModeBypass {
		return stdioOutMsg{}, livestream.PromptBypass
	}
	if !controlForMode(b.permMode).On {
		return stdioOutMsg{}, livestream.PromptWebOff
	}
	cmd, allowed := pageCommand(p.Text, b.cfg.AllowedSlashCommands)
	if !allowed || (b.cfg.NoCommandArgs && cmd.hasArgs) {
		return stdioOutMsg{}, livestream.PromptRefused
	}
	if b.bindPromptTurns && cmd.command == "" {
		id, err := livestream.NewID()
		if err != nil {
			return stdioOutMsg{}, livestream.PromptRefused
		}
		cmd.turnID = id
	}
	b.pendingPrompts[p.Seq] = cmd
	return stdioOutMsg{
		Kind:        "cmd.prompt",
		TurnID:      cmd.turnID,
		ExpiresAtMS: time.Now().UnixMilli() + maxCommandAgeMS - p.AgeMS,
		Seq:         p.Seq,
		Text:        p.Text,
	}, ""
}

func (b *stdioBridge) cancelPrompt(seq int64, why string) {
	b.enqueueEvent(fmt.Sprintf("p%d.cancelled", seq), livestream.EventPromptCancelled, struct {
		Seq int64  `json:"seq"`
		Why string `json:"why"`
	}{seq, why})
}

func (b *stdioBridge) expireCommand(seq int64) {
	b.enqueueEvent(fmt.Sprintf("cmd%d.expired", seq), livestream.EventCommandExpired, struct {
		Seq int64  `json:"seq"`
		Why string `json:"why"`
	}{seq, livestream.CommandLate})
}

func (b *stdioBridge) handleCommands(cmds []livestream.HostCommand) bool {
	for _, cmd := range cmds {
		switch cmd.Kind {
		case livestream.CommandDecision:
			if !b.cfg.RemoteDecisions || cmd.AgeMS > maxCommandAgeMS {
				b.expireCommand(cmd.Seq)
				continue
			}
			var body struct {
				RequestID string `json:"request_id"`
				Decision  string `json:"decision"`
			}
			if json.Unmarshal(cmd.Body, &body) == nil && body.RequestID != "" &&
				(body.Decision == decisionAllow || body.Decision == decisionDeny) {
				b.stateMu.Lock()
				open := controlForMode(b.permMode).On && b.openPerms[body.RequestID]
				if open {
					b.openPerms[body.RequestID] = false // Await the plugin resolution; refuse duplicate decisions.
				}
				b.stateMu.Unlock()
				if !open {
					b.expireCommand(cmd.Seq)
					continue
				}
				b.writeOut(stdioOutMsg{
					Kind:      "cmd.decision",
					RequestID: body.RequestID,
					Decision:  body.Decision,
				})
			} else {
				// The API only accepts "late" for expired commands. Never log the body.
				b.report("console: ignored malformed permission decision")
			}
		case livestream.CommandStop:
			if b.cfg.DisableStop {
				continue
			}
			if cmd.AgeMS > maxCommandAgeMS {
				b.expireCommand(cmd.Seq)
				continue
			}
			b.handleStopCommand(cmd)
		case livestream.CommandEnd:
			// Finish can let the follower cancel this context immediately.
			// Older plugins abort arbitrary local turns on cmd.end. They safely
			// ignore cmd.finish and disconnect on EOF instead.
			b.stateMu.Lock()
			target := b.webTurn()
			b.stateMu.Unlock()
			b.writeOut(stdioOutMsg{Kind: "cmd.finish", TurnID: target})
			b.finish()
			return true
		}
	}
	return false
}

// A Stop of a claimed prompt may arrive before the plugin knows its turn.
// Keep the original server age budget and never guess from the active turn.
type pendingStop struct {
	prompt   int64
	deadline time.Time
	timer    *time.Timer
}

// Bound outstanding timers even if a host receives repeated Stops for
// the same claimed prompt from multiple tabs.
const maxWaitingStops = 256

// Called under stateMu. Multiple tabs may request the same Stop.
func (b *stdioBridge) waitForTurn(prompt int64, cmd livestream.HostCommand) time.Time {
	if _, waiting := b.waitingStops[cmd.Seq]; waiting {
		return time.Time{}
	}
	if len(b.waitingStops) >= maxWaitingStops {
		b.expireCommand(cmd.Seq)
		return time.Time{}
	}
	remaining := time.Duration(maxCommandAgeMS-cmd.AgeMS) * time.Millisecond
	stop := pendingStop{prompt: prompt, deadline: time.Now().Add(remaining)}
	stop.timer = time.AfterFunc(remaining, func() {
		b.stateMu.Lock()
		defer b.stateMu.Unlock()
		if _, ok := b.waitingStops[cmd.Seq]; ok {
			delete(b.waitingStops, cmd.Seq)
			b.expireCommand(cmd.Seq)
		}
	})

	b.waitingStops[cmd.Seq] = stop
	return stop.deadline
}

func (b *stdioBridge) finishStops(prompt int64, turn string, withdrawn bool) bool {
	apply := false
	for seq, stop := range b.waitingStops {
		if stop.prompt != prompt {
			continue
		}
		stop.timer.Stop()
		delete(b.waitingStops, seq)
		if withdrawn {
			continue
		}
		if turn != "" && b.turnID != nil && *b.turnID == turn && controlForMode(b.permMode).On && time.Now().Before(stop.deadline) {
			apply = true
		} else {
			b.expireCommand(seq)
		}
	}
	return apply
}

// Called under stateMu. An active turn alone does not establish origin.
func (b *stdioBridge) webTurn() string {
	if b.webPrompt > 0 && b.turnID != nil {
		return *b.turnID
	}
	return ""
}

const stopMessage = "cmd.stop"

func (b *stdioBridge) handleStopCommand(cmd livestream.HostCommand) {
	raw := cmd.Body
	var body livestream.StopBody
	if err := json.Unmarshal(raw, &body); err != nil && len(raw) > 0 {
		b.report("console stop body: " + err.Error())
		return
	}
	b.stateMu.Lock()
	ctrlOn := controlForMode(b.permMode).On
	activeTurn := b.webTurn()
	if !ctrlOn {
		b.stateMu.Unlock()
		b.expireCommand(cmd.Seq)
		return
	}
	if body.PromptSeq > 0 {
		if _, pending := b.pendingPrompts[body.PromptSeq]; pending {
			deadline := b.waitForTurn(body.PromptSeq, cmd)
			b.stateMu.Unlock()
			// If submission raced withdrawal, prompt.read still targets the resulting turn.
			if !deadline.IsZero() {
				b.writeOut(stdioOutMsg{Kind: "cmd.withdraw", Seq: body.PromptSeq, ExpiresAtMS: deadline.UnixMilli()})
			}
			return
		}
		matches := body.PromptSeq == b.webPrompt
		b.stateMu.Unlock()
		if matches && activeTurn != "" {
			b.writeOut(stdioOutMsg{Kind: stopMessage, TurnID: activeTurn})
		} else {
			b.expireCommand(cmd.Seq)
		}
		return
	}
	b.stateMu.Unlock()
	if body.TurnID != "" && body.TurnID == activeTurn {
		b.writeOut(stdioOutMsg{Kind: stopMessage, TurnID: body.TurnID})
	} else {
		b.expireCommand(cmd.Seq)
	}
}

// readStdin pumps NDJSON lines from in in a helper goroutine so cancelling ctx
// (for example on page End or a signal) returns promptly without waiting for
// a read to unblock.
func readStdin(ctx context.Context, in io.Reader, report func(string), handle func(stdioInMsg)) {
	lines := make(chan string, 16)
	go func() {
		defer close(lines)
		reader := bufio.NewReaderSize(in, 1<<20)
		for ctx.Err() == nil {
			line, err := reader.ReadSlice('\n')
			if errors.Is(err, bufio.ErrBufferFull) {
				report("console stdio: skipping oversized line")
				for errors.Is(err, bufio.ErrBufferFull) && ctx.Err() == nil {
					_, err = reader.ReadSlice('\n')
				}
				if err == nil {
					continue
				}
				line = nil
			}
			if len(line) > 0 {
				select {
				case lines <- string(line):
				case <-ctx.Done():
					return
				}
			}
			if err != nil {
				if !errors.Is(err, io.EOF) && ctx.Err() == nil {
					report("console stdio read: " + err.Error())
				}
				return
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case raw, ok := <-lines:
			if !ok {
				return
			}
			line := strings.TrimSpace(raw)
			if line == "" {
				continue
			}
			var msg stdioInMsg
			if err := json.Unmarshal([]byte(line), &msg); err != nil {
				report("console stdio bad json: " + err.Error())
				continue
			}
			handle(msg)
		}
	}
}

const maxOpenPermissions = 256

func (b *stdioBridge) finish() {
	// Page End and plugin session.end can arrive concurrently.
	if b.cfg.Finish != nil {
		b.finishOnce.Do(b.cfg.Finish)
	}
	b.cancel()
}

func (b *stdioBridge) handleInMsg(msg stdioInMsg) {
	switch msg.Kind {
	case "permission.mode":
		b.stateMu.Lock()
		// Opt in on the private pipe. Old plugins still supply their own turn IDs.
		b.bindPromptTurns = b.bindPromptTurns || msg.BindPromptTurns
		changed := b.permMode != msg.PermissionMode
		b.permMode = msg.PermissionMode
		b.stateMu.Unlock()
		if changed {
			b.enqueueState()
		}
	case "turn.start":
		tid := msg.TurnID
		b.stateMu.Lock()
		b.phase = "active"
		b.webPrompt = 0
		b.turnID = nil
		if tid != "" {
			b.turnID = &tid
		}
		if msg.PermissionMode != "" {
			b.permMode = msg.PermissionMode
		}
		mode := b.permMode
		b.stateMu.Unlock()
		b.enqueueEvent(b.nextEventKey("e"), "turn.start", struct {
			TurnID         string `json:"turn_id"`
			PermissionMode string `json:"permission_mode"`
		}{tid, mode})
		b.enqueueState()
	case "turn.end":
		b.stateMu.Lock()
		b.phase = "idle"
		b.turnID = nil
		b.webPrompt = 0
		unresolved := b.openPerms
		b.openPerms = make(map[string]bool)
		b.stateMu.Unlock()
		// The plugin's permission hook may resume after turn.end. Close each
		// outstanding request exactly once, before posting the turn boundary.
		for reqID := range unresolved {
			b.enqueueResolution(reqID, livestream.PermissionResolve{Expired: expiredTurnEnd})
		}
		reason := msg.Reason
		switch reason {
		case "completed", "interrupted", statusFailed:
		case "":
			reason = "completed"
		default:
			reason = statusFailed
		}
		b.enqueueEvent(b.nextEventKey("e"), "turn.end", struct {
			TurnID string `json:"turn_id"`
			Reason string `json:"reason"`
		}{msg.TurnID, reason})
		b.enqueueState()
	case permissionAsk:
		if !b.cfg.RemoteDecisions || !validRequestID.MatchString(msg.RequestID) {
			return
		}
		b.stateMu.Lock()
		if _, exists := b.openPerms[msg.RequestID]; exists || !controlForMode(b.permMode).On {
			b.stateMu.Unlock()
			return
		}
		if len(b.openPerms) >= maxOpenPermissions {
			b.stateMu.Unlock()
			b.report("too many open permissions; leaving request local")
			return
		}
		b.openPerms[msg.RequestID] = true
		b.stateMu.Unlock()
		summary, truncated, redacted := summarize(msg.Summary)
		reqID := msg.RequestID
		open := livestream.PermissionOpen{
			Tool:             permissionText(msg.Tool, 256),
			Summary:          summary,
			SummaryTruncated: truncated || msg.SummaryTruncated,
			SummaryRedacted:  redacted,
		}
		b.queue.add("permission "+reqID, func(ctx context.Context) error {
			if _, err := b.cfg.Client.OpenPermission(ctx, b.cfg.SessionID, b.hostID, reqID, open); err != nil {
				return fmt.Errorf("open permission %s: %w", reqID, err)
			}
			return nil
		})
	case permissionResolved:
		res, ok := normalizePermissionResolve(msg)
		if !ok {
			return
		}
		reqID := msg.RequestID
		b.stateMu.Lock()
		_, known := b.openPerms[reqID]
		delete(b.openPerms, reqID)
		b.stateMu.Unlock()
		if !known {
			return
		}
		b.enqueueResolution(reqID, res)
	case "prompt.sent":
		b.stateMu.Lock()
		_, pending := b.pendingPrompts[msg.Seq]
		b.stateMu.Unlock()
		if pending {
			b.enqueueEvent(fmt.Sprintf("p%d.sent", msg.Seq), livestream.EventPromptSent, struct {
				Seq int64 `json:"seq"`
			}{msg.Seq})
		}
	case "prompt.forgotten":
		b.stateMu.Lock()
		delete(b.pendingPrompts, msg.Seq)
		b.finishStops(msg.Seq, "", false)
		b.stateMu.Unlock()
	case "prompt.read":
		b.stateMu.Lock()
		cmd, pending := b.pendingPrompts[msg.Seq]
		// A delayed receipt must never transfer web control to the current
		// local turn. Leave the claim intact for the matching receipt.
		if !pending || (cmd.turnID != "" && (msg.TurnID != cmd.turnID || b.turnID == nil || *b.turnID != cmd.turnID)) {
			b.stateMu.Unlock()
			return
		}
		delete(b.pendingPrompts, msg.Seq)
		var target string
		if cmd.command == "" && msg.TurnID != "" && b.turnID != nil && *b.turnID == msg.TurnID {
			b.webPrompt = msg.Seq
			target = b.webTurn()
		}
		stop := b.finishStops(msg.Seq, target, false)
		b.stateMu.Unlock()
		b.enqueueEvent(fmt.Sprintf("p%d.read", msg.Seq), livestream.EventPromptRead, struct {
			Seq    int64           `json:"seq"`
			TurnID string          `json:"turn_id"`
			Result json.RawMessage `json:"command_result,omitempty"`
		}{msg.Seq, msg.TurnID, cleanResult(cmd, msg)})
		if stop {
			b.writeOut(stdioOutMsg{Kind: stopMessage, TurnID: msg.TurnID})
		}
	case "prompt.cancelled":
		b.stateMu.Lock()
		b.finishStops(msg.Seq, "", msg.Why == livestream.PromptStopped)
		delete(b.pendingPrompts, msg.Seq)
		b.stateMu.Unlock()
		why := msg.Why
		switch why {
		case livestream.PromptRefused, livestream.PromptWebOff, livestream.PromptBypass, livestream.PromptExit, livestream.PromptStopped:
		default:
			why = livestream.PromptWriteFailed
		}
		b.cancelPrompt(msg.Seq, why)
	case "session.end":
		b.finish()
	}
}

func (b *stdioBridge) enqueueResolution(reqID string, res livestream.PermissionResolve) {
	b.queue.add("permission "+reqID+" resolve", func(ctx context.Context) error {
		if _, err := b.cfg.Client.ResolvePermission(ctx, b.cfg.SessionID, b.hostID, reqID, res); err != nil {
			return fmt.Errorf("resolve permission %s: %w", reqID, err)
		}
		return nil
	})
}

func normalizePermissionResolve(msg stdioInMsg) (livestream.PermissionResolve, bool) {
	if msg.Expired != "" {
		exp := msg.Expired
		if exp != expiredTurnEnd && exp != "session_end" {
			exp = expiredTurnEnd
		}
		return livestream.PermissionResolve{Expired: exp}, true
	}
	dec := msg.Decision
	if dec == "" {
		dec = msg.State
	}
	switch dec {
	case decisionAllow, "allowed":
		dec = decisionAllow
	case decisionDeny, "denied":
		dec = decisionDeny
	default:
		return livestream.PermissionResolve{}, false
	}
	via := msg.AnsweredVia
	if via != "terminal" {
		via = "web"
	}
	return livestream.PermissionResolve{
		Decision: dec,
		Via:      via,
		Reason:   permissionText(msg.Reason, 4096),
	}, true
}
