package console

// Prompts from the session's page (trail B2): each prompt the host's poll
// claimed is taken once: refused, /exit, or held. The host writes the held
// prompts to the agent one at a time, in seq order, each once the agent is
// idle (no turn running, no permission request open, the page's previous
// prompt done), so each starts a turn of its own; while held they stay
// claimed. Each is shown as the page's once written (and, if the end cuts
// it off before a turn took it, said so at the end), and reported: sent,
// read (by its turn, or without one for a slash command that started
// none), or cancelled with why. The reports never drop.

import (
	"fmt"
	"slices"
	"strings"

	"github.com/entireio/entire-stream/internal/livestream"
)

// consolePageRefuse are the console's own typed commands the page may not
// send: /detach is a terminal's.
var consolePageRefuse = map[string]string{
	"/detach": "/detach detaches a terminal; the page has none to detach.",
}

// commandQuiet is how long a page prompt that started no turn must leave
// the agent quiet (no report since its write or its last report) before it
// is done: the quiet rule of an ended input (endQuietBound), counted from
// the write too, so a slash command that prints nothing is done as well. A
// plain prompt the agent took but started no turn for (a dialog swallowed
// it) is done the same way, so it never holds the page's next prompts.
const commandQuiet = endQuietBound

// webPrompt is the page prompt written to the agent and not done: its
// turn hasn't ended, or (a slash command that started none) the agent
// wasn't quiet for commandQuiet yet.
type webPrompt struct {
	seq     int64
	text    string
	written bool   // the write to the agent returned
	turn    string // the turn it started ("": none yet)
	command bool   // a slash command: may start no turn
	// stopAtStart: the page stopped it before a turn started; bypass: a
	// bypass turn started before its write returned.
	stopAtStart, bypass bool
}

// cmdExit is the typed command that ends the session.
const cmdExit = "/exit"

// pageRefusal is the line a typed command from the page is refused with:
// plain prompts (cmd == "") and /exit are not refused here; Refuse and
// consolePageRefuse keep their specific messages; any other slash command
// must be in PageAllow (fail-closed).
func (h *host) pageRefusal(cmd string) (string, bool) {
	if cmd == "" || cmd == cmdExit {
		return "", false
	}
	for _, m := range []map[string]string{h.cfg.Refuse, consolePageRefuse} {
		if line, ok := m[cmd]; ok {
			return line, true
		}
	}
	if slices.Contains(h.cfg.PageAllow, cmd) {
		return "", false
	}
	if len(h.cfg.PageAllow) == 0 {
		return "slash commands must be run in the terminal.", true
	}
	return fmt.Sprintf("only %s and %s can be run from the page: run %s in the terminal.", strings.Join(h.cfg.PageAllow, ", "), cmdExit, cmd), true
}

// pagePrompt takes one claimed prompt: refused, /exit, or held for
// nextPagePrompt. Its text goes to the agent as the page sent it (leading
// indentation too): only the checks read it trimmed.
func (h *host) pagePrompt(p livestream.HostPrompt) {
	if h.ending {
		// Not reported: the server's session_ended closes it, or it stays
		// claimed if the end's drain doesn't reach the server (follow-up 154).
		return
	}
	cmd := typedCommand(p.Text)
	line, refused := h.pageRefusal(cmd)
	switch {
	case jsTrim(p.Text) == "":
		h.promptCancelled(p.Seq, livestream.PromptRefused)
	case cmd == cmdExit: // End works in watch-only: before the control check
		h.promptCancelled(p.Seq, livestream.PromptExit) // queued before the end's state
		h.notice(noticeWebExit)
		h.end()
	case !h.control().On:
		h.cfg.Log(fmt.Sprintf("console: page prompt %d: the page may not act now (%s): cancelled", p.Seq, h.control().Reason))
		h.promptCancelled(p.Seq, livestream.PromptWebOff)
	case refused:
		h.promptCancelled(p.Seq, livestream.PromptRefused)
		h.notice(fmt.Sprintf(noticeWebRefused, cmd, line))
	case len(h.perms) > 0:
		// entire-api refuses a prompt while a request is pending
		// (permission_pending); one claimed as a request opened is refused
		// here too, as a terminal's prompt waits for y/n.
		h.promptCancelled(p.Seq, livestream.PromptRefused)
		h.notice(noticeWebAsking)
	default:
		i, _ := slices.BinarySearchFunc(h.page.held, p.Seq, func(x livestream.HostPrompt, seq int64) int { return cmpSeq(x.Seq, seq) })
		h.page.held = slices.Insert(h.page.held, i, p)
	}
}

func cmpSeq(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// nextPagePrompt writes the oldest held page prompt once the agent is idle,
// the page's previous prompt is done and no terminal's prompt waits for
// its turn (termPrompt); the loop calls it after every event. With control
// off by then (bypass since the claim, a poll that stopped working), each
// is cancelled (web_off) instead. Once reporting stopped, none is written.
func (h *host) nextPagePrompt() {
	if h.quiet {
		return // goQuiet dropped them; none comes after
	}
	for len(h.page.held) > 0 && h.page.current == nil && !h.ending && !h.finished &&
		h.phase != phaseActive && len(h.perms) == 0 && !h.termPrompt {
		p := h.page.held[0]
		h.page.held = h.page.held[1:]
		if c := h.control(); !c.On {
			h.cfg.Log(fmt.Sprintf("console: page prompt %d: the page may not act now (%s): cancelled", p.Seq, c.Reason))
			h.promptCancelled(p.Seq, livestream.PromptWebOff)
			continue
		}
		h.page.current = &webPrompt{seq: p.Seq, text: p.Text, command: typedCommand(p.Text) != ""}
		h.sendPrompt(linePagePrompt, p.Text, p.Seq)
	}
}

// promptWritten is the return of the current page prompt's write: it is
// shown as the page's, then reported by what happened meanwhile.
func (h *host) promptWritten(seq int64) {
	w := h.page.current
	if w == nil || w.seq != seq || w.written {
		return
	}
	w.written = true
	h.msgs.add(wireMsg{Type: msgLine, Line: &Line{Kind: linePagePrompt, Text: w.text}})
	switch {
	case w.bypass: // its turn started in bypass and was stopped
		h.promptReport(livestream.EventPromptSent, seq, nil)
		h.promptCancelled(seq, livestream.PromptBypass)
		h.page.current = nil
	case w.turn != "": // its turn started while the write was out
		h.promptRead(seq, w.turn)
		if w.turn != h.turnID {
			h.page.current = nil // and already ended
		}
	default:
		h.promptReport(livestream.EventPromptSent, seq, nil)
		h.armCommandQuiet()
	}
}

// promptFailed is the current page prompt's failed write: cancelled
// (write_failed), unless the session is ending, which closed the agent's
// input: then the server's session_ended closes it. Either way it was
// never shown.
func (h *host) promptFailed(seq int64) {
	if w := h.page.current; w != nil && w.seq == seq {
		h.page.current = nil
		h.waiting = max(h.waiting-1, 0)
		if !h.ending {
			h.promptCancelled(seq, livestream.PromptWriteFailed)
		}
	}
}

// pageTurnStarted gives the turn that started to the current page prompt
// if no turn took it yet: read (once written), stopped at its start if the
// page asked, or, in bypass, stopped at once and cancelled (bypass): the
// page may not drive the agent in bypass. A slash command's turn too.
func (h *host) pageTurnStarted() {
	w := h.page.current
	if w == nil || w.turn != "" {
		return
	}
	w.turn = h.turnID
	switch {
	case h.mode == modeBypass:
		h.webInterrupt(false) // the bypass notice says why, not the page-stop one
		h.notice(fmt.Sprintf(noticeWebUnasked, h.cfg.Agent))
		if w.written {
			h.promptCancelled(w.seq, livestream.PromptBypass)
			h.page.current = nil
		} else {
			w.bypass = true // sent, then cancelled, once written
		}
		return
	case w.written:
		h.promptRead(w.seq, w.turn)
	}
	if w.stopAtStart {
		h.webInterrupt(true)
	}
}

// pageTurnEnded: the current page prompt is done with its turn's end once
// written (else promptWritten finishes it).
func (h *host) pageTurnEnded() {
	if w := h.page.current; w != nil && w.written && w.turn != "" && w.turn == h.turnID {
		h.page.current = nil
	}
}

// pageStopPrompt is the page's Stop of prompt seq: a held one is cancelled
// here (stopped); the current one's turn is stopped, at its start if none
// started yet.
func (h *host) pageStopPrompt(cmdSeq, seq int64) {
	w := h.page.current
	if i := slices.IndexFunc(h.page.held, func(p livestream.HostPrompt) bool { return p.Seq == seq }); i >= 0 {
		h.page.held = slices.Delete(h.page.held, i, i+1)
		h.promptCancelled(seq, livestream.PromptStopped)
		h.cfg.Log(fmt.Sprintf("console: page command %d: prompt %d stopped before it was written", cmdSeq, seq))
		return
	}
	switch {
	case w == nil || w.seq != seq:
		h.cfg.Log(fmt.Sprintf("console: page command %d: prompt %d isn't held or running here: nothing to stop", cmdSeq, seq))
	case w.turn == "":
		w.stopAtStart = true
	case h.phase != phaseActive || w.turn != h.turnID || h.interruptBy != "":
		h.cfg.Log(fmt.Sprintf("console: page command %d: turn %s isn't running or is already stopping: nothing to stop", cmdSeq, w.turn))
	default:
		h.webInterrupt(true)
	}
}

// armCommandQuiet starts the quiet wait of the current page prompt when it
// is written and started no turn: it is done (read without a turn) once
// commandQuiet passed with no report since now. Every report arms it
// again, moving its due time (quietWait).
func (h *host) armCommandQuiet() {
	if w := h.page.current; w != nil && w.written && w.turn == "" {
		h.armQuiet(quietCommand, commandQuiet)
	}
}

// commandQuietPassed: the agent was quiet for commandQuiet since the last
// arm; the current page prompt, if no turn took it meanwhile, is done:
// read without a turn. (Another prompt written since armed the wait
// again, so it isn't due yet.)
func (h *host) commandQuietPassed() {
	if w := h.page.current; w != nil && w.written && w.turn == "" {
		if !w.command {
			h.cfg.Log(fmt.Sprintf("console: page prompt %d: %s took it but started no turn in %s: done", w.seq, h.cfg.Agent, commandQuiet))
		}
		h.promptRead(w.seq, "")
		h.page.current = nil
	}
}

// webInterrupt interrupts the running turn for the page, once per turn;
// say shows the page-stop notice.
func (h *host) webInterrupt(say bool) {
	if h.phase == phaseActive && h.interruptBy == "" {
		h.interruptBy = viaWeb
		h.toAgent.push(agentOp{kind: opInterrupt})
		if say {
			h.notice(noticeWebStop)
		}
	}
}

// promptRead reports seq read by turn; turn "" is a slash command done
// without one.
func (h *host) promptRead(seq int64, turn string) {
	body := map[string]any{}
	if turn != "" {
		body[fieldTurnID] = turn
	}
	h.promptReport(livestream.EventPromptRead, seq, body)
}

func (h *host) promptCancelled(seq int64, why string) {
	h.promptReport(livestream.EventPromptCancelled, seq, map[string]any{"why": why})
}

// promptReport sends one prompt report through the queue's kept path
// (keptEvent: else the page's prompt could stay claimed or sent for ever),
// past a full control log here (entire-api takes prompt reports that move
// their prompt past its caps). Its key is the seq's and the state's, so a
// retry is the same event.
func (h *host) promptReport(kind string, seq int64, body map[string]any) {
	if body == nil {
		body = map[string]any{}
	}
	body["seq"] = seq
	h.keptEvent(fmt.Sprintf("p%d.%s", seq, strings.TrimPrefix(kind, "prompt.")), kind, body)
}
