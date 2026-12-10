//nolint:goconst // the wire's keys and values, as entire-api writes them
package streamtest

// The model's prompts from the page (Appendix B2 of entire-api's console
// B2 plan): queued waiting, claimed by a host's poll, reported by that
// host, closed by the server. Prompts share the commands' seqs but are
// never commands to the cursor: claimed by host, not by cursor.

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"time"
)

// The model's prompt caps (B2.4).
const (
	maxPromptBytes   = 16 << 10
	maxUnsentPrompts = 32
)

// idempotencySlot is a prompt posted with an Idempotency-Key: its text
// (the request's hash, entire-api's) and its answer.
type idempotencySlot struct {
	text   string
	answer any
}

// openPromptStates are the states of a prompt not yet read or cancelled.
var openPromptStates = []string{"waiting", "claimed", "sent"}

// hostPromptMove is what a host's prompt report (kind, why for
// prompt.cancelled, turn for prompt.read) moves a prompt to, and the
// states it moves it from (B2.2, entire-api's livesession.HostPromptMove).
func hostPromptMove(kind, why, turn string) (to string, from []string) {
	switch {
	case kind == "prompt.sent":
		return "sent", []string{"claimed"}
	case kind == "prompt.read" && turn == "": // a slash command done without a turn: written first
		return "read", []string{"sent"}
	case kind == "prompt.read":
		return "read", []string{"claimed", "sent"}
	case kind == "prompt.cancelled" && why == "bypass":
		return "cancelled", []string{"sent", "read"}
	case kind == "prompt.cancelled" && why == "exit":
		return "cancelled", []string{"claimed", "sent"}
	case kind == "prompt.cancelled":
		return "cancelled", []string{"claimed"}
	}
	return "", nil
}

// PromptState is page prompt seq's state, why (cancelled) and the turn
// that read it.
func (m *Model) PromptState(id string, seq int64) (state, why, turn string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.sessions[id]
	if s == nil {
		return "", "", ""
	}
	c := s.prompt(seq)
	if c == nil {
		return "", "", ""
	}
	return c.state, c.why, c.turn
}

// prompt returns seq's prompt, nil if seq is not one of the session's.
func (s *modelSession) prompt(seq int64) *modelCommand {
	if seq < 1 || seq > int64(len(s.commands)) || s.commands[seq-1].kind != "prompt" {
		return nil
	}
	return s.commands[seq-1]
}

// unsentPrompts counts the prompts not yet sent, the page's cap: waiting
// and claimed (a host holds its claims until the agent is idle).
func (s *modelSession) unsentPrompts() int {
	n := 0
	for _, c := range s.commands {
		if c.kind == "prompt" && (c.state == "waiting" || c.state == "claimed") {
			n++
		}
	}
	return n
}

// closePrompts cancels the session's prompts in states, why, with a
// prompt.cancelled each (the server's closes: host_offline and web_off
// the waiting ones; host_replaced and session_ended every open one), and
// wakes the polls when it cancelled any.
func (m *Model) closePrompts(s *modelSession, why string, states ...string) {
	closed := false
	for _, c := range s.commands {
		if c.kind == "prompt" && slices.Contains(states, c.state) {
			c.state, c.why, c.updated, closed = "cancelled", why, m.now, true
			m.append(s, "prompt.cancelled", map[string]any{"seq": c.seq, "why": why})
		}
	}
	if closed {
		m.wakePolls(s)
	}
}

// claim claims the waiting prompts for host h, oldest first, while the
// page may act (h.web), else cancels them (web_off); it reports whether it
// claimed any (the pass answers at once then).
func (m *Model) claim(s *modelSession, h *modelHost) bool {
	if !h.web {
		m.closePrompts(s, "web_off", "waiting")
		return false
	}
	claimed := false
	for _, c := range s.commands {
		if c.kind == "prompt" && c.state == "waiting" {
			c.state, c.host, c.updated, claimed = "claimed", h.id, m.now, true
			m.append(s, "prompt.claimed", map[string]int64{"seq": c.seq})
		}
	}
	return claimed
}

// claimedBy are host's claimed prompts not reported yet, in seq order
// (never nil: the answer lists [] when none).
func (s *modelSession) claimedBy(host string) []map[string]any {
	out := []map[string]any{}
	for _, c := range s.commands {
		if c.kind == "prompt" && c.state == "claimed" && c.host == host {
			out = append(out, map[string]any{"seq": c.seq, "text": c.text})
		}
	}
	return out
}

// promptReport is a host's prompt report, decoded from its normalized
// body.
type promptReport struct {
	Seq    int64  `json:"seq"`
	TurnID string `json:"turn_id"`
	Why    string `json:"why"`
}

func isPromptReport(kind string) bool {
	return kind == "prompt.sent" || kind == "prompt.read" || kind == "prompt.cancelled"
}

func decodePromptReport(body json.RawMessage) promptReport {
	var r promptReport
	_ = json.Unmarshal(body, &r) //nolint:errcheck // normalized before
	return r
}

// moves reports whether a host's prompt report moves its prompt as the
// batch starts: the host claimed it, its state is one the report moves
// from, and no earlier report of the batch named the seq (seen holds
// them). Only such a report passes the control log's caps.
func (s *modelSession) moves(host, kind string, r promptReport, seen map[int64]bool) bool {
	c := s.prompt(r.Seq)
	_, from := hostPromptMove(kind, r.Why, r.TurnID)
	first := !seen[r.Seq]
	seen[r.Seq] = true
	return c != nil && first && c.host == host && slices.Contains(from, c.state)
}

// applyPrompt moves a prompt by a report just stored, if the host claimed
// it and its state now is one the report moves from (entire-api's
// MovePrompt: a late or forbidden report leaves it as it is); it reports
// whether it moved (at dates the move).
func (s *modelSession) applyPrompt(host, kind string, r promptReport, at time.Time) bool {
	c := s.prompt(r.Seq)
	to, from := hostPromptMove(kind, r.Why, r.TurnID)
	if c == nil || c.host != host || !slices.Contains(from, c.state) {
		return false
	}
	c.state, c.updated = to, at
	switch to {
	case "read":
		c.turn = r.TurnID
	case "cancelled":
		c.why = r.Why
	}
	return true
}

// pagePrompt is POST console/prompts' write (B2.4), the host checked: none
// while a permission request is pending, at most maxUnsentPrompts not yet
// sent.
func (m *Model) pagePrompt(s *modelSession, text string) (int, any) {
	for _, p := range s.perms {
		if p.state == "pending" {
			return http.StatusConflict, refusal("permission_pending")
		}
	}
	if s.unsentPrompts() >= maxUnsentPrompts {
		return http.StatusConflict, refusal("too_many_prompts")
	}
	seq := int64(len(s.commands) + 1)
	s.commands = append(s.commands, &modelCommand{seq: seq, kind: "prompt", text: text, state: "waiting", at: m.now})
	m.append(s, "prompt.queued", map[string]int64{"seq": seq})
	m.wakePolls(s)
	return http.StatusOK, map[string]any{"$schema": "https://model/schemas/LiveConsolePromptOutputBody.json", "seq": seq, "state": "waiting"}
}

// validPromptText is entire-api's check of a page prompt's text: not
// blank, at most maxPromptBytes.
func validPromptText(text string) bool {
	return strings.TrimSpace(text) != "" && len(text) <= maxPromptBytes
}

// stopPrompt is POST console/stop {prompt_seq} (B2.4), the host h
// checked: a waiting prompt is cancelled (stopped) and queues nothing; a
// claimed or sent one, or one read by h's running turn, queues stop
// {prompt_seq}; a cancelled one, or one read by a turn that is over,
// queues nothing.
func (m *Model) stopPrompt(s *modelSession, h *modelHost, seq int64) (int, any) {
	c := s.prompt(seq)
	out := map[string]any{"$schema": "https://model/schemas/LiveConsoleStopOutputBody.json", "seq": nil}
	switch {
	case c == nil:
		return http.StatusNotFound, refusal("no_prompt")
	case c.state == "waiting":
		c.state, c.why, c.updated = "cancelled", "stopped", m.now
		m.append(s, "prompt.cancelled", map[string]any{"seq": seq, "why": "stopped"})
		m.wakePolls(s)
	case c.state == "claimed", c.state == "sent", c.state == "read" && c.turn == h.turn:
		n := m.queue(s, "stop", map[string]int64{"prompt_seq": seq}, "")
		m.append(s, "command.stop", map[string]int64{"seq": n, "prompt_seq": seq})
		out["seq"] = n
	}
	return http.StatusOK, out
}

// idempotentPrompt is POST console/prompts with an Idempotency-Key (key,
// caller p, session id), as entire-api's withIdempotency wraps the route:
// a retry with the key and the same text answers the first answer,
// replayed, and writes nothing; with another text it is 409 conflict; a refused write keeps nothing, so
// its retry runs. (entire-api's 409 for a first request still running
// can't happen here: the model answers one request at a time.)
func (m *Model) idempotentPrompt(p, id, key string, text *string, write func() (int, any)) (status int, answer any, replayed bool) {
	t := ""
	if text != nil {
		t = *text
	}
	slot := p + " " + id + " " + key
	if old, ok := m.idempotency[slot]; ok {
		if old.text != t {
			return http.StatusConflict, refusal(""), false
		}
		return http.StatusOK, old.answer, true
	}
	status, answer = write()
	if status == http.StatusOK {
		m.idempotency[slot] = idempotencySlot{text: t, answer: answer}
	}
	return status, answer, false
}
