package console

// Web control (trail B1): the session's page sends Stop, Allow/Deny and
// End; entire-api holds them as commands, and the host long-polls
// host/commands/claim for them. The poller only fetches: the loop decides what to
// stop, answer or end.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// The poller's timing.
const (
	commandsWait = 20 * time.Second // host/commands/claim's wait: the server's cap, under its 30 s request timeout
	pollEarly    = time.Second      // an answer with neither commands nor claimed prompts back sooner came early: pause this long
	// unsupportedPause is the least wait after an answer without
	// host/commands/claim (an older replica during a rolling deploy, or a server
	// from before web control): it may take them later.
	unsupportedPause = 30 * time.Second
	// pollFailsOff is how many polls in a row must fail before the page
	// watches only: one 503, 429 or network error is retried with control
	// still on. Counted, not timed: a failure's wait grows (the stream's
	// backoff), so three take a few seconds at least.
	pollFailsOff = 3
	// commandLate is the oldest a page's Stop or Allow/Deny is applied (its
	// age_ms, by the server's clock): one older (the host's poll was away
	// or slow) may no longer be what the person meant, another turn or
	// request may be the one they see now. It is reported
	// (command.expired late), and the terminals say so.
	commandLate = 30 * time.Second
)

// stopsReporting reports whether err is a refusal after which the host
// stops reporting (host.refused's goQuiet cases): another host, someone
// else's session or no push (403), the session gone.
func stopsReporting(err error) bool {
	he, ok := errors.AsType[*livestream.HostError](err)
	return ok && (he.StatusCode == http.StatusForbidden ||
		he.Code == livestream.CodeHostSuperseded || he.Code == livestream.CodeAlreadyRunning || he.Code == livestream.CodeNoLiveSession)
}

// commandPoller long-polls host/commands/claim on its own goroutine, beside the
// heartbeat, and hands each answer to the loop.
type commandPoller struct {
	clock clock
	// delay is the wait before retry n (the stream's RetryDelay).
	delay func(n int, after time.Duration) time.Duration
	poll  func(ctx context.Context, after int64, hasAfter bool, wait time.Duration) (livestream.HostCommands, error)
	// got hands an answer to the loop, in order, with the poll's after
	// (hasAfter false: the server read after its stored cursor).
	got func(after int64, hasAfter bool, c livestream.HostCommands)
	// working tells the loop each change of whether polling works: true
	// at a 200 after none or after control went off, false after a 200 at
	// a server without host/commands/claim or at the pollFailsOff-th failure in
	// a row. Only while it works does the host take the page's commands,
	// so only then may the page act (webControl).
	working func(bool)
	// refused gets a refusal that stops the host's reporting
	// (stopsReporting); the poller stops.
	refused func(err error)
	// log writes a line to the session's status log.
	log func(string)
}

// run polls until ctx ends or a refusal that stops the host's reporting;
// every other failure is polled again, a server without host/commands/claim no
// sooner than unsupportedPause. The first poll has no after (the server
// starts at its stored cursor) and asks wait=0: its 200 is what turns
// control on. Control goes off at once only for a server without
// host/commands/claim; any other failure turns it off once pollFailsOff polls
// in a row failed (a passing 503 leaves the page in control).
func (p *commandPoller) run(ctx context.Context) {
	var after int64
	hasAfter, fails, up, lastLogged := false, 0, false, ""
	setUp := func(v bool) {
		if v != up {
			up = v
			p.working(v)
		}
	}
	// logOnce logs a failure once per run of the same failure.
	logOnce := func(msg string) {
		if msg != lastLogged {
			lastLogged = msg
			p.log(msg)
		}
	}
	wait := time.Duration(0)
	for {
		start := p.clock.Now()
		c, err := p.poll(ctx, after, hasAfter, wait)
		if ctx.Err() != nil {
			return
		}
		var pause time.Duration
		wait = commandsWait
		switch {
		case err == nil:
			setUp(true)
			fails, lastLogged = 0, ""
			p.got(after, hasAfter, c)
			after, hasAfter = c.Cursor, true
			if len(c.Commands) == 0 && len(c.Claimed) == 0 && p.clock.Now().Sub(start) < pollEarly {
				pause = pollEarly
			}
		case stopsReporting(err):
			p.refused(err)
			return
		case errors.Is(err, livestream.ErrConsoleUnsupported):
			// A server (or a replica of it) without host/commands/claim: the page
			// watches only (control not_supported) until one answers.
			// Nothing for the terminals.
			setUp(false)
			logOnce("console: this Entire server has no host/commands/claim: the session's page watches only until it has")
			fails++
			pause, wait = max(p.delay(fails, 0), unsupportedPause), 0
		case livestream.Retryable(err):
			fails++
			setUp(up && fails < pollFailsOff)
			pause, wait = p.delay(fails, livestream.RetryAfterOf(err)), 0
		default:
			// A refusal the host reports through (invalid_cursor,
			// host_not_registered, a 422, an answer too large, a cell that
			// doesn't hold the repo): keep polling, from the stored cursor.
			logOnce(fmt.Sprintf("console: polling the page's commands: %v: polling again from the stored cursor", err))
			fails++
			setUp(up && fails < pollFailsOff)
			pause, wait, hasAfter = p.delay(fails, 0), 0, false
		}
		if pause > 0 {
			select {
			case <-ctx.Done():
				return
			case <-p.clock.After(pause):
			}
		}
	}
}

// pageCommands is the loop's bookkeeping of the page's commands: the seqs
// handled and not yet passed by an answered poll's after; and of its
// prompts (trail B2).
type pageCommands struct {
	seen map[int64]bool
	// taken are the seqs of the claimed prompts the loop took: a plain
	// set, never pruned (no bookkeeping of what the server still lists).
	taken map[int64]bool
	// held are the page prompts taken and not written yet, in seq order;
	// current is the one written and not done (prompts.go).
	held    []livestream.HostPrompt
	current *webPrompt
}

// take returns the claimed prompts not taken yet, in the order listed,
// and marks them.
func (p *pageCommands) take(claimed []livestream.HostPrompt) []livestream.HostPrompt {
	if p.taken == nil {
		p.taken = map[int64]bool{}
	}
	var out []livestream.HostPrompt
	for _, c := range claimed {
		if !p.taken[c.Seq] {
			p.taken[c.Seq] = true
			out = append(out, c)
		}
	}
	return out
}

// fresh returns the commands of an answer to a poll from after (hasAfter
// false: from the stored cursor) that weren't handled yet, in the order
// listed, and marks them handled. It first forgets the seqs at or below
// after: the server's stored cursor passed them, so no answer lists them
// again.
func (p *pageCommands) fresh(after int64, hasAfter bool, cs []livestream.HostCommand) []livestream.HostCommand {
	if p.seen == nil {
		p.seen = map[int64]bool{}
	}
	if hasAfter {
		maps.DeleteFunc(p.seen, func(seq int64, _ bool) bool { return seq <= after })
	}
	var out []livestream.HostCommand
	for _, c := range cs {
		if !p.seen[c.Seq] {
			p.seen[c.Seq] = true
			out = append(out, c)
		}
	}
	return out
}

// commands handles an answer of host/commands/claim (the poll's after with it):
// each command once, in seq order. While the session ends, and once
// reporting stopped (goQuiet), nothing is taken. Stop and Allow/Deny act only while the page may act (control on:
// a switch to watch-only leaves a queued one unapplied); End ends the
// session in watch-only too.
func (h *host) commands(after int64, hasAfter bool, c livestream.HostCommands) {
	if h.quiet {
		return // a poll answer in flight when reporting stopped: not taken
	}
	for _, p := range h.page.take(c.Claimed) { // first: a Stop in the same answer finds its prompt
		h.pagePrompt(p)
	}
	for _, cmd := range h.page.fresh(after, hasAfter, c.Commands) {
		if h.ending {
			return
		}
		on := h.control().On
		switch cmd.Kind {
		case livestream.CommandEnd:
			h.notice(noticeWebEnd)
			h.end()
		case livestream.CommandStop:
			h.pageStop(cmd, on)
		case livestream.CommandDecision:
			h.pageDecision(cmd, on)
		default:
			h.cfg.Log(fmt.Sprintf("console: page command %d: kind %q unknown: skipped", cmd.Seq, cmd.Kind))
		}
	}
}

// pageStop stops the turn the page named: the running one by its id (B1),
// or page prompt prompt_seq (B2: pageStopPrompt). At most once per turn;
// by web.
func (h *host) pageStop(cmd livestream.HostCommand, on bool) {
	var b livestream.StopBody
	switch {
	case json.Unmarshal(cmd.Body, &b) != nil || (b.TurnID == "") == (b.PromptSeq == 0):
		h.cfg.Log(fmt.Sprintf("console: page command %d: stop without one turn or prompt: skipped", cmd.Seq))
		return
	case h.late(cmd, "Stop"):
		return
	case !on:
		h.cfg.Log(fmt.Sprintf("console: page command %d: stop while the page watches only: not applied", cmd.Seq))
		return
	}
	if b.PromptSeq != 0 {
		h.pageStopPrompt(cmd.Seq, b.PromptSeq)
		return
	}
	if h.phase != phaseActive || b.TurnID != h.turnID || h.interruptBy != "" {
		h.cfg.Log(fmt.Sprintf("console: page command %d: turn %s isn't running or is already stopping: nothing to stop", cmd.Seq, b.TurnID))
		return
	}
	h.webInterrupt(true)
}

// pageDecision applies the page's Allow/Deny to a request still open
// here: the first answer the loop sees wins. Once the running turn is
// stopping (a Stop from the page queued before it, or Ctrl-C), a decision
// is not applied: the request expires with the turn, as the page's Stop
// asked.
func (h *host) pageDecision(cmd livestream.HostCommand, on bool) {
	var b struct {
		RequestID string `json:"request_id"`
		Decision  string `json:"decision"`
	}
	switch {
	case json.Unmarshal(cmd.Body, &b) != nil || b.RequestID == "" || (b.Decision != decisionAllow && b.Decision != decisionDeny):
		h.cfg.Log(fmt.Sprintf("console: page command %d: a decision without a request or an allow/deny: skipped", cmd.Seq))
	case h.late(cmd, map[string]string{decisionAllow: "Allow", decisionDeny: "Deny"}[b.Decision]):
	case !on:
		h.cfg.Log(fmt.Sprintf("console: page command %d: decision while the page watches only: not applied", cmd.Seq))
	case h.perms[b.RequestID] != nil && h.interruptBy != "":
		h.cfg.Log(fmt.Sprintf("console: page command %d: request %s's turn is stopping: not applied (it expires with the turn)", cmd.Seq, b.RequestID))
	case !h.answerVia(b.RequestID, b.Decision == decisionAllow, viaWeb):
		h.cfg.Log(fmt.Sprintf("console: page command %d: request %s was already answered", cmd.Seq, b.RequestID))
	default:
		h.notice(noticeWebAnswered)
	}
}

// late reports whether the page's Stop or Allow/Deny cmd (what: the
// page's button) waited past commandLate: it is not applied, entire-api
// hears so (command.expired late, never dropped: the page shows the
// command's end) and the terminals say so. Late wins over every other
// reason not to apply it: the person sees why.
func (h *host) late(cmd livestream.HostCommand, what string) bool {
	if cmd.AgeMS <= commandLate.Milliseconds() {
		return false
	}
	h.cfg.Log(fmt.Sprintf("console: page command %d: %d ms old, over %s: not applied", cmd.Seq, cmd.AgeMS, commandLate))
	h.keptEvent(fmt.Sprintf("c%d.expired", cmd.Seq), livestream.EventCommandExpired,
		map[string]any{"seq": cmd.Seq, "why": livestream.CommandLate})
	h.notice(fmt.Sprintf(noticeWebLate, what))
	return true
}
