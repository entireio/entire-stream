package acpdebug

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// Event markers. Each lifecycle event is one log line starting with one.
const (
	markInfo    = "●"
	markIdle    = "◆"
	markResume  = "↻"
	markFailure = "✗"
	markWarn    = "⚠"
	markEnd     = "■"
)

// Session statuses.
const (
	statusActive       = "active"       // a turn is running
	statusIdle         = "idle"         // waiting for user input
	statusClosed       = "closed"       // session/close
	statusEnded        = "ended"        // connection deleted
	statusDisconnected = "disconnected" // stream dropped without DELETE
)

// Bound retained child links per parent, including ended/reparented children.
// This accommodates the observer's entire 256-child budget on a single root;
// it is not a global bound on this debug server's session registry.
const maxChildrenPerSession = 256

// failedStopReasons end a turn abnormally. "cancelled" is user intent, not a
// failure.
var failedStopReasons = map[string]bool{"refusal": true, "max_tokens": true, "max_turn_requests": true, "error": true}

// History caps per session (for session/load replay): at most historyLimit
// messages and historyBytesLimit bytes, so a --debug server stays bounded.
// They are variables only so tests can lower them.
//
// Apart from the child-link cap, other state grows for the process lifetime (a
// debug tool): the sessions, order and deleted maps and each session's
// Callers map are never pruned.
var (
	historyLimit      = 10_000
	historyBytesLimit = 64 << 20
)

// histEntry is one stored session/update. seq is tracker-wide and strictly
// increasing, so histories of related sessions can be merged in arrival order.
type histEntry struct {
	seq uint64
	raw []byte
}

type toolCall struct {
	Name   string `json:"name,omitempty"`
	Title  string `json:"title,omitempty"`
	Status string `json:"status"` // last ACP status, never rewritten
	// Abandoned is set when the turn or session ended while the call was
	// still pending/in_progress.
	Abandoned bool `json:"abandoned,omitempty"`
	// Permission is how a permission question about the call was decided
	// (option, kind, and who decided), from the client's mirrored decision.
	Permission string `json:"permission,omitempty"`
	turn       int    // turn the call belongs to; calls made between turns belong to the next one
}

type turn struct {
	StartedAt  time.Time       `json:"startedAt"`
	StopReason string          `json:"stopReason,omitempty"`
	Usage      json.RawMessage `json:"usage,omitempty"`  // the agent's token usage for the turn, as reported
	By         string          `json:"by,omitempty"`     // who prompted it
	Prompt     string          `json:"prompt,omitempty"` // what they asked (text, shortened)
}

// promptPreviewLen bounds the prompt text kept on a turn.
const promptPreviewLen = 120

// shorten keeps s on one line and at most n runes.
func shorten(s string, n int) string {
	s = strings.Join(strings.Fields(oneLine(s)), " ")
	if r := []rune(s); len(r) > n {
		return string(r[:n-1]) + "…"
	}
	return s
}

// promptText returns the text of a prompt's content blocks.
func promptText(blocks []json.RawMessage) string {
	var parts []string
	for _, b := range blocks {
		var c struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if json.Unmarshal(b, &c) == nil {
			if c.Type == "text" {
				parts = append(parts, c.Text)
			} else if c.Type != "" {
				parts = append(parts, "<"+c.Type+">")
			}
		}
	}
	return strings.Join(parts, " ")
}

type child struct {
	SessionID string `json:"sessionId"`
	Name      string `json:"name,omitempty"`
	State     string `json:"state,omitempty"`
}

// session is everything the debug server knows about one ACP session.
// Exported fields are served by /debug/sessions.
type session struct {
	ID             string               `json:"sessionId"`
	Parent         string               `json:"parent,omitempty"`
	Name           string               `json:"name,omitempty"`
	Title          string               `json:"title,omitempty"`
	ReadOnly       bool                 `json:"readOnly,omitempty"` // hook observer: no remote agent control
	Agent          string               `json:"agent,omitempty"`    // agentInfo name and version, from a mirroring client's _meta.entire.agent ("(program)" without agentInfo)
	Tokens         tokenUsage           `json:"tokens"`             // sum of the turns' usage
	Cwd            string               `json:"cwd,omitempty"`
	Status         string               `json:"status"`
	Owner          identity             `json:"owner"`
	OwnerConn      string               `json:"ownerConn"`
	Conn           string               `json:"conn"`
	Callers        map[string]string    `json:"callers"` // identity key → label
	Viewers        map[string]string    `json:"viewers"` // connection → identity label; loaded/resumed, always forwarded to
	Writers        map[string]string    `json:"writers"` // connection → identity label; created/posted, forwarded to once their session stream is open
	CreatedAt      time.Time            `json:"createdAt"`
	UpdatedAt      time.Time            `json:"updatedAt"`
	Turns          []turn               `json:"turns"`
	Updates        map[string]int       `json:"updates"`
	Tools          map[string]*toolCall `json:"toolCalls"`
	ToolNames      map[string]int       `json:"toolNames"`
	Skills         map[string]int       `json:"skills"`
	Subagents      []*child             `json:"subagents"`
	Tasks          map[string]*task     `json:"tasks,omitempty"`          // subagent launches by toolCallId (tasks.go)
	SubagentTokens *tokenUsage          `json:"subagentTokens,omitempty"` // sum of the tasks' reported tokens
	Commands       []string             `json:"commands,omitempty"`
	Meta           map[string]int       `json:"metaNamespaces"`
	Protocols      map[string]int       `json:"protocols"`
	Warnings       int                  `json:"warnings"`
	Failures       int                  `json:"failures"`
	MaxMessage     int                  `json:"maxMessageBytes"`
	Forwarded      int                  `json:"forwarded"`

	history      []histEntry
	historyBytes int
	// replaying is set between a mirroring client's replay start and end
	// events (session/load history): those updates are history, not turns.
	// replayConn set it; its leaving, or anyone else prompting, clears it.
	replaying  bool
	replayConn string
	// replayDup: the replaying session already had content here, so the
	// replayed updates are copies, logged but not recorded or forwarded.
	replayDup bool
	// content: an update other than session_info_update (or a prompt) was
	// seen. An observer announces a session with info updates before its
	// replay; those alone don't make the replay a copy.
	content bool
	// queued are prompts sent while a turn was running; each starts its
	// turn when the one before ends (agents run prompts one at a time).
	queued     []turn
	histWarned bool
	// expiredWarned records identity keys already warned about for an
	// expired credential, so the warning fires once per session and identity.
	expiredWarned map[string]bool
	// taskOfCall maps a call made inside a subagent to its task's launching
	// toolCallId; copilotWarned is the open Copilot task set last warned
	// about; fromTask marks a child session created from a task (ends
	// without the summary block).
	taskOfCall    map[string]string
	copilotWarned string
	fromTask      bool
	// announced: the client named this child session itself (subagent_spawned
	// and co.), so it streams its own updates and lifecycle.
	announced bool
}

func (s *session) turnOpen() bool {
	return len(s.Turns) > 0 && s.Turns[len(s.Turns)-1].StopReason == ""
}

func (s *session) closedOrEnded() bool {
	return s.Status == statusClosed || s.Status == statusEnded
}

// tracker derives session state and lifecycle events from the messages the
// server sees. It knows nothing about HTTP; the server feeds it.
type tracker struct {
	mu       sync.Mutex
	now      func() time.Time
	sessions map[string]*session
	order    []string
	deleted  map[string]bool // connection IDs that sent DELETE
	histSeq  uint64          // last history sequence number handed out
	// outbox holds task changes for live views, latest per task and target,
	// in first-recorded order; the server drains it (takeTaskChanges).
	outbox    map[string]int
	outboxSeq []taskChange
}

func newTracker(now func() time.Time) *tracker {
	return &tracker{now: now, sessions: map[string]*session{}, deleted: map[string]bool{}}
}

// call is the request context the tracker needs.
type call struct {
	Conn  string
	Who   identity
	Proto string
}

type events []string

func (e *events) add(mark, format string, args ...any) {
	*e = append(*e, mark+" "+fmt.Sprintf(format, args...))
}

func (t *tracker) newSession(id string, c call) *session {
	now := t.now()
	s := &session{
		ID: id, Status: statusIdle, Owner: c.Who, OwnerConn: c.Conn, Conn: c.Conn,
		Callers: map[string]string{c.Who.Key: c.Who.Label}, Viewers: map[string]string{}, Writers: map[string]string{c.Conn: c.Who.Label}, CreatedAt: now, UpdatedAt: now,
		Updates: map[string]int{}, Tools: map[string]*toolCall{}, ToolNames: map[string]int{},
		Skills: map[string]int{}, Meta: map[string]int{}, Protocols: map[string]int{}, expiredWarned: map[string]bool{},
		Tasks: map[string]*task{}, taskOfCall: map[string]string{},
	}
	t.sessions[id] = s
	t.order = append(t.order, id)
	return s
}

// label renders a session for the log: children show their parent chain.
func (t *tracker) label(id string) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.labelLocked(id)
}

func (t *tracker) labelLocked(id string) string {
	return t.labelSeenLocked(id, map[string]bool{})
}

// labelSeenLocked guards against parent cycles with a visited set.
func (t *tracker) labelSeenLocked(id string, seen map[string]bool) string {
	s, ok := t.sessions[id]
	if !ok || s.Parent == "" || seen[id] {
		return id
	}
	seen[id] = true
	l := t.labelSeenLocked(s.Parent, seen) + " › " + id
	if s.Name != "" {
		l += fmt.Sprintf(" %q", s.Name)
	}
	return l
}

// touch records that caller c addressed session s, flagging ownership and
// connection changes. verb describes the action, e.g. "resumed".
//
// s.Conn is the connection the session lives on: DELETE of it ends the
// session and its disconnect marks it disconnected. Only a writer moves it.
// A viewer (a connection that loaded or resumed the session) never does,
// else a viewer's DELETE would end the owner's live session. Loading or
// resuming moves it only when the session has no live home (rehomeLocked).
func (t *tracker) touch(s *session, c call, verb string, ev *events) {
	s.UpdatedAt = t.now()
	if c.Proto != "" {
		s.Protocols[c.Proto]++
	}
	if c.Who.Expired && !s.expiredWarned[c.Who.Key] {
		s.expiredWarned[c.Who.Key] = true
		s.Warnings++
		ev.add(markWarn, "credential for %s is expired", c.Who.Label)
	}
	if _, seen := s.Callers[c.Who.Key]; !seen {
		s.Callers[c.Who.Key] = c.Who.Label
		if c.Who.Key != s.Owner.Key {
			s.Warnings++
			ev.add(markWarn, "session %s %s by %s on %s (owner %s, created on %s)",
				s.ID, verb, c.Who.Label, c.Conn, s.Owner.Label, s.OwnerConn)
		}
	}
	if _, viewer := s.Viewers[c.Conn]; !viewer && verb != "loaded" && verb != "resumed" {
		t.rehomeLocked(s, c, verb, ev)
	}
}

// rehomeLocked moves session s onto c's connection.
func (t *tracker) rehomeLocked(s *session, c call, verb string, ev *events) {
	if c.Conn == "" || c.Conn == s.Conn {
		return
	}
	ev.add(markResume, "session %s %s on %s by %s (was on %s)", s.ID, verb, c.Conn, c.Who.Label, s.Conn)
	s.Conn = c.Conn
	if s.Status == statusDisconnected {
		s.Status = statusIdle
	}
}

// created records a session the server just created via session/new.
func (t *tracker) created(id, cwd string, c call) events {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.newSession(id, c)
	s.Cwd = cwd
	var ev events
	ev.add(markInfo, "session %s created by %s on %s", id, c.Who.Label, c.Conn)
	return ev
}

// lookup returns the session, creating it if this is the first time it is
// seen (an agent-side client may never send session/new).
func (t *tracker) lookup(id string, c call, via string, ev *events) *session {
	if s, ok := t.sessions[id]; ok {
		return s
	}
	s := t.newSession(id, c)
	ev.add(markInfo, "session %s first seen via %s from %s on %s", id, via, c.Who.Label, c.Conn)
	return s
}

// target is a viewer stream a session/update must be forwarded to.
type target struct {
	Conn string
	Key  string // the session stream the participant is on
	// Always is set for viewers (loaded/resumed): forward even before their
	// stream opens. Writers are forwarded to only once they opened it.
	Always bool
}

// isPreview reports whether raw is a session/update carrying a live
// preview (_meta.entire.preview): forwarded to current viewers, never kept
// for replay.
func isPreview(raw []byte) bool {
	if !bytes.Contains(raw, []byte(`"preview"`)) {
		return false
	}
	var m struct {
		Params struct {
			Update struct {
				Meta struct {
					Entire struct {
						Preview json.RawMessage `json:"preview"`
					} `json:"entire"`
				} `json:"_meta"`
			} `json:"update"`
		} `json:"params"`
	}
	return json.Unmarshal(raw, &m) == nil && len(m.Params.Update.Meta.Entire.Preview) > 0
}

// recordHistoryLocked stores raw for session/load replay unless a history
// limit would be exceeded; the first refusal is warned about once.
func (t *tracker) recordHistoryLocked(s *session, raw []byte, ev *events) {
	if isPreview(raw) {
		return // live only: the final message replaces it
	}
	// After the first refusal nothing more is stored, so a replay is a clean
	// prefix of the session rather than one with holes in it.
	if !s.histWarned && len(s.history) < historyLimit && s.historyBytes+len(raw) <= historyBytesLimit {
		t.histSeq++
		s.history = append(s.history, histEntry{seq: t.histSeq, raw: raw})
		s.historyBytes += len(raw)
		return
	}
	if !s.histWarned {
		s.histWarned = true
		s.Warnings++
		ev.add(markWarn, "history for %s truncated for replay (limit reached)", s.ID)
	}
}

// observeForward updates state for one inbound JSON-RPC message (raw is its
// exact bytes) and returns the lifecycle events it caused, plus the viewer
// streams a session/update must be forwarded to. sessID is the session the
// message addresses. Recording history and choosing targets happen under
// the same lock as attachViewer, so every update reaches a viewer exactly
// once: in the load replay or live, never both.
func (t *tracker) observeForward(c call, m message, raw []byte, sessID string) (events, []target) {
	t.mu.Lock()
	defer t.mu.Unlock()
	var ev events

	// Responses POSTed back by the client side (e.g. an agent-side client
	// answering session/prompt, or a permission reply).
	if m.Method == "" {
		if len(m.Error) > 0 {
			ev.add(markFailure, "error response id=%s: %s", m.ID, errorText(m.Error))
			if sessID != "" {
				s := t.lookup(sessID, c, "error response", &ev)
				t.touch(s, c, "answered", &ev)
				s.Failures++
			}
			return ev, nil
		}
		var r struct {
			StopReason string `json:"stopReason"`
		}
		if sessID != "" {
			s := t.lookup(sessID, c, "response", &ev)
			t.touch(s, c, "answered", &ev)
			if json.Unmarshal(m.Result, &r) == nil && r.StopReason != "" {
				t.turnEndedLocked(s, r.StopReason, &ev)
			}
		}
		return ev, nil
	}

	switch m.Method {
	case "authenticate":
		var p struct {
			MethodID string `json:"methodId"`
		}
		_ = json.Unmarshal(m.Params, &p)
		ev.add(markInfo, "authenticate method=%s by %s", p.MethodID, c.Who.Label)
		return ev, nil
	case "session/list":
		return ev, nil
	}
	if sessID == "" {
		return ev, nil
	}

	var fwd []target
	switch m.Method {
	case "session/load", "session/resume":
		verb := "loaded"
		if m.Method == "session/resume" {
			verb = "resumed"
		}
		s, known := t.sessions[sessID]
		if !known {
			s = t.newSession(sessID, c)
			s.Warnings++
			ev.add(markWarn, "%s of unknown session %s (a real agent would error)", m.Method, sessID)
			// Loading never makes a writer; viewers join via attachViewer.
			delete(s.Writers, c.Conn)
		}
		// A session with no live home (closed, ended, or its client gone) is
		// taken over by whoever loads it: that is a client reconnecting. A
		// live one stays where it is and the loader only watches.
		homeless := s.closedOrEnded() || s.Status == statusDisconnected || t.deleted[s.Conn]
		if s.closedOrEnded() {
			ev.add(markResume, "session %s %s after it %s", sessID, verb, s.Status)
			s.Status = statusIdle
		}
		t.touch(s, c, verb, &ev)
		if homeless {
			t.rehomeLocked(s, c, verb, &ev)
		} else if c.Conn != "" && c.Conn != s.Conn {
			ev.add(markResume, "session %s %s on %s by %s (stays on %s)", sessID, verb, c.Conn, c.Who.Label, s.Conn)
		}
	case "session/close":
		s := t.lookup(sessID, c, m.Method, &ev)
		t.touch(s, c, "closed", &ev)
		t.endLocked(s, statusClosed, "closed by "+c.Who.Label, &ev)
		clear(s.Viewers)
		clear(s.Writers)
	case "session/prompt":
		s := t.lookup(sessID, c, m.Method, &ev)
		t.touch(s, c, "prompted", &ev)
		if s.closedOrEnded() {
			s.Warnings++
			ev.add(markWarn, "prompt for %s session %s", s.Status, s.ID)
		}
		writerLocked(s, c)
		var p struct {
			Prompt []json.RawMessage `json:"prompt"`
		}
		_ = json.Unmarshal(m.Params, &p)
		t.stopStaleReplayLocked(s, c.Conn, &ev)
		t.promptTurnLocked(s, c.Who.Label, promptText(p.Prompt), &ev)
	case "session/cancel":
		s := t.lookup(sessID, c, m.Method, &ev)
		t.touch(s, c, "cancelled", &ev)
		ev.add(markInfo, "cancel requested for %s by %s", sessID, c.Who.Label)
	case "session/update":
		if t.observeUpdate(c, m, raw, sessID, &ev) {
			fwd = t.targetsLocked(sessID, c.Conn)
		}
		if s, ok := t.sessions[sessID]; ok {
			s.Forwarded += len(fwd)
		}
	default:
		if sessID == "" {
			break // connection-level (e.g. _entire/agent_error): no session to track
		}
		s := t.lookup(sessID, c, m.Method, &ev)
		t.touch(s, c, "addressed", &ev)
	}
	return ev, fwd
}

// kindSessionInfo is the update kind observers announce sessions and
// replays with.
const kindSessionInfo = "session_info_update"

// observerAnnounce reports whether u is a hook observer's session
// announcement (_meta.entire.observer).
func observerAnnounce(u update) bool {
	var e struct {
		Observer json.RawMessage `json:"observer"`
	}
	return u.Kind == kindSessionInfo && json.Unmarshal(u.Meta["entire"], &e) == nil && e.Observer != nil
}

// It reports whether the update should be forwarded to participants: not
// a replayed copy of history they already have.
func (t *tracker) observeUpdate(c call, m message, raw []byte, sessID string, ev *events) bool {
	_, u, ok := parseUpdate(m.Params)
	s := t.lookup(sessID, c, "session/update", ev)
	t.touch(s, c, "updated", ev)
	writerLocked(s, c)
	if !ok {
		s.Warnings++
		ev.add(markWarn, "session/update without a parsable update object")
		return true
	}
	// A capability restriction is authoritative even if it arrives during
	// replay; never leave existing children controllable behind replay gating.
	// Only a live session becomes read-only: a closed client session must
	// not, or a second announcement would reopen it (below).
	becameReadOnly := !s.ReadOnly && !s.closedOrEnded() && observerReadOnly(u)
	if becameReadOnly {
		t.markReadOnlyLocked(s)
	}
	// A history replay (session/load) the mirroring client brackets with
	// replay start/end markers. Replayed updates are history, not new
	// activity: they never start or end turns or change tool state. If this
	// server already tracked the session, they are copies and only logged.
	if state := replayState(u); state != "" {
		if state == "start" {
			s.replaying, s.replayConn, s.replayDup = true, c.Conn, s.content
			if s.replayDup {
				ev.add(markResume, "replay of %s: already tracked here, so the replayed updates are logged but not recorded or forwarded again", s.ID)
			}
		} else {
			s.replaying, s.replayDup = false, false
		}
		t.recordHistoryLocked(s, append([]byte(nil), raw...), ev)
		s.Updates[u.Kind]++
		if state != "start" {
			t.startQueuedLocked(s, ev) // a prompt queued during the replay
		}
		return true
	}
	// Observer child discovery/completion is live lifecycle metadata, not
	// replayed transcript content. Parent backfill must not swallow child links
	// or completion signals while independent child readers are streaming.
	observerChildEvent := s.ReadOnly && strings.HasPrefix(u.Kind, "subagent_")
	if s.replaying && c.Conn == s.replayConn && !observerChildEvent && !becameReadOnly {
		if s.replayDup {
			return false
		}
		t.recordHistoryLocked(s, append([]byte(nil), raw...), ev)
		s.Updates[u.Kind]++
		s.content = s.content || u.Kind != kindSessionInfo
		return true
	}
	if s.closedOrEnded() && s.ReadOnly && observerAnnounce(u) {
		// A hook observer announces a session again when its agent starts
		// it again (Pi /reload, a resume): live again, like a resume.
		ev.add(markResume, "session %s reopened by its observer after it %s", s.ID, s.Status)
		s.Status = statusIdle
	}
	if s.closedOrEnded() && !observerChildEvent {
		s.Warnings++
		ev.add(markWarn, "update for %s session %s", s.Status, s.ID)
	}
	if len(raw) > s.MaxMessage {
		s.MaxMessage = len(raw)
	}
	t.recordHistoryLocked(s, append([]byte(nil), raw...), ev)
	s.Updates[u.Kind]++
	s.content = s.content || u.Kind != kindSessionInfo
	for _, ns := range metaNamespaces(u.Meta) {
		s.Meta[ns]++
	}
	if !knownUpdates[u.Kind] {
		s.Warnings++
		ev.add(markWarn, "unrecognized sessionUpdate %q (logged raw)", u.Kind)
	}

	switch u.Kind {
	case "user_message_chunk", "user_message":
		// A client's echo of its own prompt (acp-chat mirrors typed prompts
		// this way): that person prompted the turn.
		text := promptText([]json.RawMessage{u.Content})
		t.stopStaleReplayLocked(s, c.Conn, ev)
		if !s.turnOpen() {
			t.promptTurnLocked(s, c.Who.Label, text, ev)
		} else if last := &s.Turns[len(s.Turns)-1]; last.By == c.Who.Label && !s.replaying {
			last.Prompt = shorten(last.Prompt+text, promptPreviewLen) // a prompt in several chunks
		}
	case "agent_message_chunk", "agent_thought_chunk", "agent_message":
		if !s.turnOpen() {
			t.turnStartedLocked(s, "agent output without a prompt", ev)
		}
	case "tool_call":
		if u.ToolCallID == "" {
			s.Warnings++
			ev.add(markWarn, "tool call without toolCallId")
			break
		}
		tc := &toolCall{Name: u.toolName(), Title: u.Title, Status: firstNonEmpty(u.Status, "pending"), turn: toolTurn(s)}
		s.Tools[u.ToolCallID] = tc
		if tc.Name != "" {
			s.ToolNames[tc.Name]++
		}
		if sk := u.skill(); sk != "" {
			s.Skills[sk]++
			ev.add(markInfo, "skill %s invoked (%s)", sk, u.ToolCallID)
		}
		t.toolStatusLocked(s, u.ToolCallID, tc, ev)
		t.applyTaskLocked(s, c, u, tc, ev)
	case "tool_call_update":
		if u.ToolCallID == "" {
			s.Warnings++
			ev.add(markWarn, "tool call without toolCallId")
			break
		}
		tc, known := s.Tools[u.ToolCallID]
		if !known {
			s.Warnings++
			ev.add(markWarn, "tool_call_update for unannounced tool call %s", u.ToolCallID)
			tc = &toolCall{Name: u.toolName(), Status: "pending", turn: toolTurn(s)}
			s.Tools[u.ToolCallID] = tc
		}
		if u.Status != "" {
			tc.Status = u.Status
		}
		if u.Title != "" {
			tc.Title = u.Title
		}
		t.toolStatusLocked(s, u.ToolCallID, tc, ev)
		t.applyTaskLocked(s, c, u, tc, ev)
	case "state_update":
		if u.State == "idle" {
			t.turnEndedLocked(s, firstNonEmpty(u.StopReason, "unspecified"), ev)
		} else if !s.turnOpen() {
			t.turnStartedLocked(s, "state "+u.State, ev)
		}
	case "session_info_update":
		if u.Title != "" {
			s.Title = u.Title
		}
		var e struct {
			TurnEnd *struct {
				StopReason string `json:"stopReason"`
			} `json:"turnEnd"`
			Agent *struct {
				Initialize struct {
					AgentInfo struct {
						Name    string `json:"name"`
						Version string `json:"version"`
					} `json:"agentInfo"`
				} `json:"initialize"`
				SessionParams struct {
					Cwd string `json:"cwd"`
				} `json:"sessionParams"`
				Command string `json:"command"`
			} `json:"agent"`
		}
		decoded := json.Unmarshal(u.Meta["entire"], &e) == nil
		if decoded && e.Agent != nil {
			ai := e.Agent.Initialize.AgentInfo
			s.Agent = strings.TrimSpace(sanitizeClaim(ai.Name) + " " + sanitizeClaim(ai.Version))
			if s.Agent == "" && e.Agent.Command != "" {
				// No agentInfo: name it by the program the client ran.
				s.Agent = "(" + sanitizeClaim(e.Agent.Command) + ")"
			}
			// The session/new (or load/resume) request the client sent its
			// agent: the session's working directory.
			if cwd := e.Agent.SessionParams.Cwd; cwd != "" {
				s.Cwd = cwd
			}
		}
		// Hook observers never send session/prompt, so there is no prompt
		// response to close their turns. Their metadata is the end signal.
		// Restrict this to observers: acp-chat already sent a response and may
		// have started a queued turn before its matching metadata arrives.
		if decoded && s.ReadOnly && !s.replaying && e.TurnEnd != nil {
			t.turnEndedLocked(s, firstNonEmpty(e.TurnEnd.StopReason, "unspecified"), ev)
		}
		t.recordUsageLocked(s, u.Meta["entire"])
		t.recordPermissionLocked(s, c, u.Meta["entire"])
		var x struct {
			AgentExit *struct {
				Error string `json:"error"`
			} `json:"agentExit"`
		}

		if json.Unmarshal(u.Meta["entire"], &x) == nil && x.AgentExit != nil {
			s.Failures++
			ev.add(markFailure, "agent for %s exited: %s", s.ID, oneLine(x.AgentExit.Error))
		}
	case "available_commands_update":
		s.Commands = s.Commands[:0]
		for _, cmd := range u.AvailableCommands {
			s.Commands = append(s.Commands, cmd.Name)
		}
	case "subagent_spawned", "subagent_update":
		childID := firstNonEmpty(u.SubagentSessionID, u.SessionID)
		if childID == "" {
			s.Warnings++
			ev.add(markWarn, "%s without a child session ID", u.Kind)
			break
		}
		name := firstNonEmpty(u.Name, u.Title)
		ch := t.childLocked(s, childID, c, ev)
		if ch == nil {
			break
		}
		if name != "" && ch.Name != name {
			ch.Name = name
			t.sessions[childID].Name = name
			ev.add(markInfo, "subagent %s %q spawned by %s", childID, name, s.ID)
		}
		t.sessions[childID].announced = true
		// Pi names the call that launched the child; one call can run
		// several (parallel tasks or a chain).
		if tk := s.Tasks[u.ToolCallID]; tk != nil {
			switch {
			case tk.ChildID == "" && tk.hint == "":
				tk.hint = childID
			case tk.ChildID != "" && !tk.hasChild(childID):
				t.addChildLocked(s, tk, ch, ev)
			}
		}
		t.childAnnouncedLocked(s, ch, ev)
	case "subagent_state_update":
		if u.SubagentSessionID == "" {
			s.Warnings++
			ev.add(markWarn, "subagent_state_update without subagentSessionId")
			break
		}
		ch := t.childLocked(s, u.SubagentSessionID, c, ev)
		if ch == nil {
			break
		}
		ch.State = u.State
		t.sessions[u.SubagentSessionID].announced = true
		t.childAnnouncedLocked(s, ch, ev)
		if u.State == "failed" || u.State == "disconnected" {
			s.Failures++
			ev.add(markFailure, "subagent %s %s", u.SubagentSessionID, u.State)
		} else {
			ev.add(markInfo, "subagent %s %s", u.SubagentSessionID, u.State)
		}
		if !subagentTerminal(u.State) {
			if s.ReadOnly {
				// A Stop hook can be followed by more work in the same child.
				// Mark it active before resumed content/tools arrive, without
				// reopening the parent or fabricating a conversation turn.
				t.sessions[u.SubagentSessionID].Status = statusActive
			}
			break
		}
		// Close out the child session.
		cs := t.sessions[u.SubagentSessionID]
		if cs.turnOpen() {
			cs.Turns[len(cs.Turns)-1].StopReason = u.State
		}
		t.endLocked(cs, statusEnded, "subagent "+u.State, ev)
	case "async_task_state_update", "compaction_update":
		state := firstNonEmpty(u.State, u.Status)
		if state == "failed" {
			s.Failures++
			ev.add(markFailure, "%s %s failed", u.Kind, firstNonEmpty(u.AsyncTaskID, u.CompactionID))
		}
	case "notice":
		if u.Severity == "error" {
			s.Failures++
			ev.add(markFailure, "notice: %s", preview(firstNonEmpty(u.Title, u.Description)))
		}
	}
	return true
}

func observerReadOnly(u update) bool {
	const infoKind = "session_info_update"
	const namespace = "entire"
	if u.Kind != infoKind {
		return false
	}
	var meta struct {
		Observer struct {
			ReadOnly bool `json:"readOnly"`
		} `json:"observer"`
	}
	return json.Unmarshal(u.Meta[namespace], &meta) == nil && meta.Observer.ReadOnly
}

// stateRunning is the state of a subagent known only to be working.
const stateRunning = "running"

// subagentRunning lists subagent states that mean it is still working; any
// other state ends the subagent's session.
var subagentRunning = map[string]bool{"pending": true, "started": true, stateRunning: true, "in_progress": true, "active": true}

func subagentTerminal(state string) bool { return !subagentRunning[state] }

// writerLocked records c as a participant that writes to the session.
// Loading or resuming does not make a writer: viewers join only through
// attachViewer, which keeps replay and live forwarding exactly-once.
func writerLocked(s *session, c call) {
	if s.closedOrEnded() {
		return
	}
	if _, viewer := s.Viewers[c.Conn]; c.Conn != "" && !viewer {
		s.Writers[c.Conn] = c.Who.Label
	}
}

// toolTurn is the turn a tool call made now belongs to: the open turn, or
// the next one when none is open (so calls made before any turn are swept at
// the first turn end).
func toolTurn(s *session) int {
	if s.turnOpen() {
		return len(s.Turns)
	}
	return len(s.Turns) + 1
}

// childLocked returns the subagent entry, registering the child session. It
// returns nil (after a counted warning) when the child-link cap is reached or
// linking would make the child its own parent or ancestor.
func (t *tracker) childLocked(parent *session, childID string, c call, ev *events) *child {
	for _, ch := range parent.Subagents {
		if ch.SessionID == childID {
			return ch
		}
	}
	if len(parent.Subagents) >= maxChildrenPerSession {
		parent.Warnings++
		ev.add(markWarn, "subagent limit reached for %s (%d); child link ignored", parent.ID, maxChildrenPerSession)
		return nil
	}
	seen := map[string]bool{}
	for id := parent.ID; id != "" && !seen[id]; {
		if id == childID {
			parent.Warnings++
			ev.add(markWarn, "subagent cycle: %s is %s or its ancestor; ignored", childID, parent.ID)
			return nil
		}
		seen[id] = true
		p, ok := t.sessions[id]
		if !ok {
			break
		}
		id = p.Parent
	}
	ch := &child{SessionID: childID}
	parent.Subagents = append(parent.Subagents, ch)
	cs, ok := t.sessions[childID]
	if !ok {
		cs = t.newSession(childID, c)
	}
	cs.Parent = parent.ID
	if parent.ReadOnly {
		t.markReadOnlyLocked(cs)
	}
	return ch
}

// Read-only is sticky and inherited at link creation, before child content or
// metadata can arrive. Also cover children discovered before the parent's flag.
func (t *tracker) markReadOnlyLocked(root *session) {
	pending := []*session{root}
	seen := make(map[string]bool)
	for len(pending) > 0 {
		s := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if s == nil || seen[s.ID] {
			continue
		}
		seen[s.ID] = true
		s.ReadOnly = true
		for _, ch := range s.Subagents {
			if child := t.sessions[ch.SessionID]; child != nil && child.Parent == s.ID {
				pending = append(pending, child)
			}
		}
	}
}

func (t *tracker) toolStatusLocked(s *session, id string, tc *toolCall, ev *events) {
	if tc.Status == "failed" {
		s.Failures++
		ev.add(markFailure, "tool call %s %s failed", id, firstNonEmpty(tc.Name, tc.Title))
	}
}

// stopStaleReplayLocked ends a replay that someone other than the replaying
// client is talking over: its client went away without an end event.
func (t *tracker) stopStaleReplayLocked(s *session, conn string, ev *events) {
	if s.replaying && conn != s.replayConn {
		s.replaying = false
		t.startQueuedLocked(s, ev)
	}
}

// promptAbandoned settles a prompt that will not run (refused, or never
// answered): it leaves the queue if still queued, or, if its turn is the one
// running, that turn ends with reason. It reports what it did, or "".
func (t *tracker) promptAbandoned(sessID, by, prompt, reason string) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	s, ok := t.sessions[sessID]
	if !ok {
		return ""
	}
	if t.dequeueLocked(s, by, prompt) {
		return fmt.Sprintf("%s queued prompt from %s dropped from %s", markInfo, by, sessID)
	}
	if s.turnOpen() {
		if last := s.Turns[len(s.Turns)-1]; last.By == by && last.Prompt == prompt {
			var ev events
			t.turnEndedLocked(s, reason, &ev)
			return strings.Join(ev, "; ")
		}
	}
	return ""
}

// dequeueLocked removes the first queued prompt from by asking prompt.
func (t *tracker) dequeueLocked(s *session, by, prompt string) bool {
	for i, q := range s.queued {
		if q.By == by && q.Prompt == prompt {
			s.queued = append(s.queued[:i], s.queued[i+1:]...)
			return true
		}
	}
	return false
}

// stubAnswered records the stub's end_turn answer to a prompt: a prompt
// queued behind a running turn is dropped (the running turn is not its
// own); otherwise its turn ends.
func (t *tracker) stubAnswered(sessID, by, prompt string, c call) events {
	t.mu.Lock()
	s, ok := t.sessions[sessID]
	if ok && t.dequeueLocked(s, by, prompt) {
		t.mu.Unlock()
		return events{fmt.Sprintf("%s stub answered the queued prompt from %s; the running turn continues", markInfo, by)}
	}
	t.mu.Unlock()
	return t.turnEnded(sessID, "end_turn", c)
}

// ancestors returns id and its parents, nearest first.
func (t *tracker) ancestors(id string) []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []string
	seen := map[string]bool{}
	for id != "" && !seen[id] {
		seen[id] = true
		out = append(out, id)
		s, ok := t.sessions[id]
		if !ok {
			break
		}
		id = s.Parent
	}
	return out
}

// startQueuedLocked starts the turn of the oldest queued prompt, if any.
// During a replay it waits: replayed history starts no turns, and the
// queued prompt starts when the replay ends.
func (t *tracker) startQueuedLocked(s *session, ev *events) {
	if len(s.queued) == 0 || s.turnOpen() || s.closedOrEnded() || s.replaying {
		return
	}
	q := s.queued[0]
	s.queued = s.queued[1:]
	why := "queued prompt from " + q.By
	if q.Prompt != "" {
		why += fmt.Sprintf(": %q", q.Prompt)
	}
	t.turnStartedLocked(s, why, ev)
	last := &s.Turns[len(s.Turns)-1]
	last.By, last.Prompt = q.By, q.Prompt
}

// promptTurnLocked starts a turn prompted by who, asking text, or queues it
// while another turn runs.
func (t *tracker) promptTurnLocked(s *session, who, text string, ev *events) {
	if s.replaying {
		return
	}
	text = shorten(text, promptPreviewLen)
	if s.turnOpen() {
		s.queued = append(s.queued, turn{By: who, Prompt: text})
		ev.add(markInfo, "prompt from %s queued in %s: turn %d is still running", who, s.ID, len(s.Turns))
		return
	}
	why := "prompt from " + who
	if text != "" {
		why += fmt.Sprintf(": %q", text)
	}
	t.turnStartedLocked(s, why, ev)
	if last := &s.Turns[len(s.Turns)-1]; last.By == "" {
		last.By, last.Prompt = who, text
	}
}

// turnContext returns the session's current (or last) turn: its number,
// who prompted it and what they asked; n is 0 when there is none.
// With ended, it is the last turn that has ended instead (a turn end's
// details arrive after a queued prompt may have started the next turn).
func (t *tracker) turnContext(sessID string, ended bool) (n int, by, prompt string, open bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	s, ok := t.sessions[sessID]
	if !ok || len(s.Turns) == 0 {
		return 0, "", "", false
	}
	i := len(s.Turns) - 1
	if ended {
		for i >= 0 && s.Turns[i].StopReason == "" {
			i--
		}
		if i < 0 {
			return 0, "", "", false
		}
	}
	return i + 1, s.Turns[i].By, s.Turns[i].Prompt, s.turnOpen()
}

// decider names who decided a permission question, as a mirroring client
// reports it in _meta.entire.permission.by: "user" (typed at the client),
// "auto" (the client approved it unasked) or "cancel" refer to the client
// that posted the decision; anything else is already an identity.
func decider(by string, poster identity) (who, how string) {
	switch by {
	case "user":
		return poster.Label, "answering in the client's terminal"
	case "auto":
		return poster.Label, "'s client automatically (no prompt shown)"
	case "cancel":
		return poster.Label, "cancelled (turn cancelled or input closed)"
	}
	return by, ""
}

// recordPermissionLocked keeps a mirrored permission decision on its tool call.
func (t *tracker) recordPermissionLocked(s *session, c call, entire json.RawMessage) {
	var e struct {
		Permission *struct {
			State      string `json:"state"`
			ToolCallID string `json:"toolCallId"`
			Name       string `json:"name"`
			Kind       string `json:"kind"`
			By         string `json:"by"`
		} `json:"permission"`
	}
	if json.Unmarshal(entire, &e) != nil || e.Permission == nil || e.Permission.State == "pending" {
		return
	}
	p := e.Permission
	tc, ok := s.Tools[p.ToolCallID]
	if !ok {
		return
	}
	who, _ := decider(p.By, c.Who)
	switch {
	case p.State == "selected" && p.By == "auto":
		tc.Permission = fmt.Sprintf("%q (%s) auto-approved by %s's client", sanitizeClaim(p.Name), sanitizeClaim(p.Kind), who)
	case p.State == "selected":
		tc.Permission = fmt.Sprintf("%q (%s) by %s", sanitizeClaim(p.Name), sanitizeClaim(p.Kind), sanitizeClaim(who))
	default:
		tc.Permission = sanitizeClaim(p.State) + " by " + sanitizeClaim(who)
	}
}

func (t *tracker) turnStartedLocked(s *session, why string, ev *events) {
	if s.replaying {
		return // replayed history (session/load), not a new turn
	}
	s.Turns = append(s.Turns, turn{StartedAt: t.now()})
	// closed/ended stay terminal until load/resume; the turn is still recorded.
	if !s.closedOrEnded() {
		s.Status = statusActive
	}
	ev.add(markInfo, "turn %d started in %s (%s)", len(s.Turns), s.ID, why)
}

// turnEnded records the end of the current turn (the server's own stub
// session/prompt reply goes through here).
func (t *tracker) turnEnded(sessID, stopReason string, c call) events {
	t.mu.Lock()
	defer t.mu.Unlock()
	var ev events
	if sessID == "" {
		return ev
	}
	t.turnEndedLocked(t.lookup(sessID, c, "turn end", &ev), stopReason, &ev)
	return ev
}

func (t *tracker) turnEndedLocked(s *session, stopReason string, ev *events) {
	if !s.turnOpen() {
		if len(s.Turns) > 0 {
			// Duplicate end signal for a turn that already ended: keep its
			// accounting, but let a real reason replace "unspecified". That
			// reason was never counted, so count it now if it is a failure.
			if last := &s.Turns[len(s.Turns)-1]; last.StopReason == "unspecified" && stopReason != "unspecified" {
				last.StopReason = stopReason
				if failedStopReasons[stopReason] {
					s.Failures++
					ev.add(markFailure, "turn %d in %s stopped: %s", len(s.Turns), s.ID, stopReason)
				}
			}
			return
		}
		s.Turns = append(s.Turns, turn{StartedAt: t.now()}) // end without a start
	}
	s.Turns[len(s.Turns)-1].StopReason = stopReason
	n := len(s.Turns)
	t.unfinishedToolsLocked(s, fmt.Sprintf("turn %d ended", n), n, ev)
	if failedStopReasons[stopReason] {
		s.Failures++
		ev.add(markFailure, "turn %d in %s stopped: %s", n, s.ID, stopReason)
	}
	if !s.closedOrEnded() {
		s.Status = statusIdle
		ev.add(markIdle, "turn %d ended (%s), %s waiting for input", n, stopReason, s.ID)
	}
	t.startQueuedLocked(s, ev)
}

// unfinishedToolsLocked warns about tool calls still pending/in progress.
// A turn end sweeps only that turn's calls; turnN 0 (session end) sweeps all.
// Abandoned calls are marked and never warned about again.
func (t *tracker) unfinishedToolsLocked(s *session, when string, turnN int, ev *events) {
	var open []string
	for id, tc := range s.Tools {
		if tc.Abandoned || (turnN != 0 && tc.turn != turnN) {
			continue
		}
		if tc.Status == "pending" || tc.Status == "in_progress" {
			open = append(open, fmt.Sprintf("%s(%s)", id, tc.Status))
			tc.Abandoned = true
			if tk := s.Tasks[id]; tk != nil && !tk.Abandoned {
				logTaskStart(tk, ev)
				tk.Abandoned = true
				ev.add(markEnd, "subagent %s abandoned (%s)", id, when)
				t.endChildLocked(s, tk, "abandoned", ev)
				t.taskChangedLocked(s, tk)
			}
		}
	}
	if len(open) > 0 {
		sort.Strings(open)
		s.Warnings++
		ev.add(markWarn, "%s with unfinished tool calls: %s", when, strings.Join(open, ", "))
	}
}

func (t *tracker) endLocked(s *session, status, why string, ev *events) {
	if s.closedOrEnded() {
		return
	}
	t.unfinishedToolsLocked(s, "session "+status, 0, ev)
	s.Status = status
	ev.add(markEnd, "session %s %s: %s", s.ID, status, why)
	// Background children it created end after its summary (which shows
	// their outcome as unknown), so the summary follows its own end line.
	kids := t.backgroundChildrenLocked(s)
	if !s.fromTask { // a task's child holds no updates of its own
		*ev = append(*ev, t.summaryLocked(s)...)
	}
	for _, cs := range kids {
		t.endLocked(cs, statusEnded, "parent session "+status+", outcome unknown", ev)
	}
}

// connDeleted ends every live session attached to the connection.
func (t *tracker) connDeleted(conn string) events {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.deleted[conn] = true
	var ev events
	for _, s := range t.sessions {
		if s.replaying && s.replayConn == conn {
			s.replaying = false // its replay will never end
			t.startQueuedLocked(s, &ev)
		}
	}
	for _, id := range t.order {
		s := t.sessions[id]
		if label, ok := s.Viewers[conn]; ok {
			delete(s.Viewers, conn)
			ev.add(markInfo, "%s stopped watching %s (connection deleted)", label, id)
		}
		delete(s.Writers, conn)
		if s.Conn == conn {
			t.endLocked(s, statusEnded, "connection "+conn+" deleted", &ev)
		}
	}
	return ev
}

// viewerGone removes a viewer-only connection (a browser live view) from
// every session. Unlike connDeleted it records nothing in t.deleted, which
// would otherwise grow by one entry per page open.
func (t *tracker) viewerGone(conn string) events {
	t.mu.Lock()
	defer t.mu.Unlock()
	var ev events
	for _, id := range t.order {
		s := t.sessions[id]
		if label, ok := s.Viewers[conn]; ok {
			delete(s.Viewers, conn)
			ev.add(markInfo, "%s stopped watching %s", label, id)
		}
		delete(s.Writers, conn)
	}
	return ev
}

// connStreamGone is called once a client whose connection stream closed has
// stayed fully idle for the grace period. Unless it sent DELETE, its sessions
// are marked disconnected.
func (t *tracker) connStreamGone(conn string) events {
	t.mu.Lock()
	defer t.mu.Unlock()
	var ev events
	for _, s := range t.sessions {
		if s.replaying && s.replayConn == conn {
			s.replaying = false // its replay will never end
			t.startQueuedLocked(s, &ev)
		}
	}
	if t.deleted[conn] {
		return ev
	}
	for _, id := range t.order {
		s := t.sessions[id]
		if s.Conn != conn || s.closedOrEnded() || s.Status == statusDisconnected {
			continue
		}
		s.Status = statusDisconnected
		s.Warnings++
		ev.add(markWarn, "session %s: client disconnected from %s without DELETE", id, conn)
	}
	return ev
}

// isChildOf reports whether child is a known subagent session of parent.
// within reports whether id is root or one of its descendants (subagents,
// their subagents, ...): a parent's viewers see those sessions too.
func (t *tracker) within(id, root string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	seen := map[string]bool{}
	for id != "" && !seen[id] {
		if id == root {
			return true
		}
		seen[id] = true
		s, ok := t.sessions[id]
		if !ok {
			return false
		}
		id = s.Parent
	}
	return false
}

func (t *tracker) isChildOf(child, parent string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	s, ok := t.sessions[child]
	return ok && s.Parent == parent
}

// targetsLocked lists everyone in a session and its ancestors (a parent's
// participants also see its subagents), excluding the sender.
func (t *tracker) targetsLocked(sessID, sender string) []target {
	var out []target
	seen := map[string]bool{sender: true}
	visited := map[string]bool{} // a parent cycle must never loop
	for id := sessID; id != "" && !visited[id]; {
		visited[id] = true
		s, ok := t.sessions[id]
		if !ok {
			break
		}
		for conn := range s.Viewers {
			if !seen[conn] {
				seen[conn] = true
				out = append(out, target{Conn: conn, Key: id, Always: true})
			}
		}
		for conn := range s.Writers {
			if !seen[conn] {
				seen[conn] = true
				out = append(out, target{Conn: conn, Key: id})
			}
		}
		id = s.Parent
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Conn < out[j].Conn })
	return out
}

// promptUpdates records a session/prompt's content as user_message_chunk
// updates (ACP's session/load replays user messages too) and returns them
// with the participants to forward them to, atomically like observeForward.
func (t *tracker) promptUpdates(sessID string, c call, params json.RawMessage) ([][]byte, []target, events) {
	var p struct {
		Prompt []json.RawMessage `json:"prompt"`
	}
	if json.Unmarshal(params, &p) != nil || len(p.Prompt) == 0 {
		return nil, nil, nil
	}
	if sessID == "" {
		return nil, nil, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	s, ok := t.sessions[sessID]
	if !ok {
		return nil, nil, nil
	}
	var raws [][]byte
	var ev events
	// Queued behind a running turn (observeForward queued it just now):
	// viewers then show it as waiting, not as the start of a new turn.
	entire := map[string]any{"from": c.Who.Label}
	if n := len(s.queued); n > 0 && s.queued[n-1].By == c.Who.Label {
		entire["queued"] = true
	}
	for _, block := range p.Prompt {
		raw, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
			"sessionId": sessID,
			"update": map[string]any{"sessionUpdate": "user_message_chunk", "content": block,
				"_meta": map[string]any{"entire": entire}},
		}})
		raws = append(raws, raw)
		t.recordHistoryLocked(s, raw, &ev)
		s.content = true
	}
	fwd := t.targetsLocked(sessID, c.Conn)
	s.Forwarded += len(fwd) * len(raws)
	return raws, fwd, ev
}

// replayState returns a replay marker's state ("start", "end"), or "".
func replayState(u update) string {
	if u.Kind != "session_info_update" || len(u.Meta["entire"]) == 0 {
		return ""
	}
	var e struct {
		Replay *struct {
			State string `json:"state"`
		} `json:"replay"`
	}
	if json.Unmarshal(u.Meta["entire"], &e) != nil || e.Replay == nil {
		return ""
	}
	return e.Replay.State
}

// recordUsageLocked keeps the token usage a turn-end event carries (the
// agent's prompt response) on the turn that just ended, and adds it to the
// session's totals.
func (t *tracker) recordUsageLocked(s *session, entire json.RawMessage) {
	var e struct {
		TurnEnd *struct {
			Response struct {
				Usage json.RawMessage `json:"usage"`
			} `json:"response"`
		} `json:"turnEnd"`
	}
	if json.Unmarshal(entire, &e) != nil || e.TurnEnd == nil || len(e.TurnEnd.Response.Usage) == 0 || len(s.Turns) == 0 {
		return
	}
	var u tokenUsage
	if json.Unmarshal(e.TurnEnd.Response.Usage, &u) != nil {
		return
	}
	// The turn that just ended: a queued prompt's turn may already run.
	i := len(s.Turns) - 1
	for i >= 0 && s.Turns[i].StopReason == "" {
		i--
	}
	if i < 0 {
		return
	}
	last := &s.Turns[i]
	if last.Usage != nil {
		return // already counted (a repeated turn end)
	}
	last.Usage = append(json.RawMessage(nil), e.TurnEnd.Response.Usage...)
	s.Tokens.Input += u.Input
	s.Tokens.Output += u.Output
	s.Tokens.CachedRead += u.CachedRead
	s.Tokens.CachedWrite += u.CachedWrite
	s.Tokens.Thought += u.Thought
	s.Tokens.Total += u.Total
}

// agentLabel names the agent speaking in a session for the log: "agent",
// plus its name and version once known (a subagent speaks as its root's).
func (t *tracker) agentLabel(sessID string) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	seen := map[string]bool{}
	for id := sessID; id != "" && !seen[id]; {
		seen[id] = true
		s, ok := t.sessions[id]
		if !ok {
			break
		}
		if s.Agent != "" {
			return roleAgent + " " + s.Agent
		}
		id = s.Parent
	}
	return roleAgent
}

// participants returns who should see what sender sends to the session.
func (t *tracker) participants(sessID, sender string) []target {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.targetsLocked(sessID, sender)
}

// driver returns the connection that drives the session's agent (its home
// connection, a writer), unless that is sender or the session is over.
func (t *tracker) driver(sessID, sender string) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	s, ok := t.sessions[sessID]
	if !ok || s.closedOrEnded() || s.Conn == "" || s.Conn == sender {
		return ""
	}
	if _, writer := s.Writers[s.Conn]; !writer {
		return ""
	}
	return s.Conn
}

// attachViewer registers c.Conn as a live viewer of the session and, when
// replay is set, returns the history to replay, atomically with respect to
// observeForward. When both replay and tasks are set (live views), it also
// returns the task snapshot frames (taskSnapshotLocked) under the same lock.
func (t *tracker) attachViewer(sessID string, c call, replay, tasks bool) ([][]byte, events, [][]byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	var ev events
	s, ok := t.sessions[sessID]
	if !ok {
		return nil, ev, nil
	}
	if _, already := s.Viewers[c.Conn]; !already {
		s.Viewers[c.Conn] = c.Who.Label
		delete(s.Writers, c.Conn)
		ev.add(markInfo, "%s watching %s on %s (live updates forwarded)", c.Who.Label, sessID, c.Conn)
	}
	if !replay {
		return nil, ev, nil
	}
	hist, dropped := t.replayLocked(s)
	if dropped > 0 {
		s.Warnings++
		ev.add(markWarn, "replay of %s truncated: %d oldest update(s) dropped (merged history with subagents exceeds the replay limit)", sessID, dropped)
	}
	var snap [][]byte
	if tasks {
		snap = t.taskSnapshotLocked(s)
	}
	return hist, ev, snap
}

// refusesControl keeps observer sessions read-only before a request is tracked
// or forwarded. The producing connection alone may announce session closure.
func (t *tracker) refusesControl(id, conn, method string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.sessions[id]
	if s == nil || !s.ReadOnly {
		return false
	}
	switch method {
	case "session/prompt", "session/cancel", "session/set_mode", "session/set_model", "session/set_config_option", methodRequestPermission:
		return true
	case "session/close":
		return conn != s.Conn
	default:
		return false
	}
}

// known reports whether the session exists. Sessions are never deleted, so a
// true answer stays true.
func (t *tracker) known(id string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	_, ok := t.sessions[id]
	return ok
}

// replayLocked returns the session's history merged with that of all its
// descendants (subagents, their subagents, ...), ordered by arrival. Live
// forwarding already sends a descendant's updates to its ancestors' viewers,
// so replay must cover them too.
// The merged result is capped like one session's history (historyLimit
// entries, historyBytesLimit bytes), keeping the most recent updates; dropped
// reports how many older ones were left out.
func (t *tracker) replayLocked(root *session) (out [][]byte, dropped int) {
	var all []histEntry
	visited := map[string]bool{} // cycles are rejected; stay defensive
	var walk func(s *session)
	walk = func(s *session) {
		if visited[s.ID] {
			return
		}
		visited[s.ID] = true
		all = append(all, s.history...)
		for _, ch := range s.Subagents {
			// Follow only children that still point back: a re-parented
			// subagent stays in its old parent's Subagents list, but live
			// forwarding (targetsLocked) follows Parent, and replay must match.
			if cs, ok := t.sessions[ch.SessionID]; ok && cs.Parent == s.ID {
				walk(cs)
			}
		}
	}
	walk(root)
	sort.Slice(all, func(i, j int) bool { return all[i].seq < all[j].seq })
	start, size := len(all), 0
	for start > 0 && len(all)-start < historyLimit && size+len(all[start-1].raw) <= historyBytesLimit {
		start--
		size += len(all[start].raw)
	}
	out = make([][]byte, 0, len(all)-start)
	for _, e := range all[start:] {
		out = append(out, e.raw)
	}
	return out, start
}

type sessionInfo struct {
	SessionID string `json:"sessionId"`
	Cwd       string `json:"cwd"` // required by ACP's SessionInfo; empty when unknown
	Title     string `json:"title,omitempty"`
	UpdatedAt string `json:"updatedAt"`
}

// list answers session/list with top-level sessions, optionally by cwd.
func (t *tracker) list(cwd string) []sessionInfo {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := []sessionInfo{}
	for _, id := range t.order {
		s := t.sessions[id]
		if s.Parent != "" || (cwd != "" && s.Cwd != cwd) {
			continue
		}
		out = append(out, sessionInfo{SessionID: s.ID, Cwd: s.Cwd, Title: s.Title, UpdatedAt: s.UpdatedAt.UTC().Format(time.RFC3339)})
	}
	return out
}

// snapshot returns all session state as JSON for /debug/sessions.
func (t *tracker) snapshot() []byte {
	t.mu.Lock()
	defer t.mu.Unlock()
	all := make([]*session, 0, len(t.order))
	for _, id := range t.order {
		all = append(all, t.sessions[id])
	}
	b, _ := json.MarshalIndent(all, "", "  ")
	return b
}

// finalSummaries summarizes sessions still live at shutdown.
func (t *tracker) finalSummaries() events {
	t.mu.Lock()
	defer t.mu.Unlock()
	var ev events
	for _, id := range t.order {
		if s := t.sessions[id]; !s.closedOrEnded() {
			ev.add(markEnd, "session %s still %s at shutdown", id, s.Status)
			ev = append(ev, t.summaryLocked(s)...)
		}
	}
	return ev
}

// summaryLocked renders the per-session coverage report.
func (t *tracker) summaryLocked(s *session) events {
	var ev events
	line := func(format string, args ...any) { ev = append(ev, "    "+fmt.Sprintf(format, args...)) }

	line("owner %s  duration %s  status %s", s.Owner.Label, s.UpdatedAt.Sub(s.CreatedAt).Round(time.Millisecond), s.Status)
	reasons := make([]string, 0, len(s.Turns))
	for _, tr := range s.Turns {
		reasons = append(reasons, firstNonEmpty(tr.StopReason, "open"))
	}
	line("turns: %d %s", len(s.Turns), bracket(strings.Join(reasons, ", ")))
	line("updates: %s", countList(s.Updates))
	var done, failed, unfinished, abandoned int
	for _, tc := range s.Tools {
		switch {
		case tc.Status == "completed":
			done++
		case tc.Status == "failed":
			failed++
		default:
			unfinished++
			if tc.Abandoned {
				abandoned++
			}
		}
	}
	abandonedNote := ""
	if abandoned > 0 {
		abandonedNote = fmt.Sprintf(", abandoned %d", abandoned)
	}
	line("tool calls: %d (completed %d, failed %d, unfinished %d%s)  tools: %s", len(s.Tools), done, failed, unfinished, abandonedNote, countList(s.ToolNames))
	if len(s.Skills) > 0 {
		line("skills: %s", countList(s.Skills))
	}
	if len(s.Subagents) > 0 {
		var subs []string
		for _, ch := range s.Subagents {
			subs = append(subs, fmt.Sprintf("%s %q (%s)", ch.SessionID, ch.Name, firstNonEmpty(ch.State, stateRunning)))
		}
		line("subagents: %s", strings.Join(subs, ", "))
	}
	if len(s.Commands) > 0 {
		line("commands: /%s", strings.Join(s.Commands, " /"))
	}
	if len(s.Meta) > 0 {
		line("_meta namespaces: %s", countList(s.Meta))
	}
	callers := make([]string, 0, len(s.Callers))
	for _, l := range s.Callers {
		callers = append(callers, l)
	}
	sort.Strings(callers)
	line("callers: %s  protocols: %s", strings.Join(callers, ", "), countList(s.Protocols))
	if len(s.Viewers) > 0 {
		viewers := make([]string, 0, len(s.Viewers))
		for _, l := range s.Viewers {
			viewers = append(viewers, l)
		}
		sort.Strings(viewers)
		line("viewers: %s", strings.Join(viewers, ", "))
	}
	if s.Forwarded > 0 {
		line("forwarded to viewers: %d message(s)", s.Forwarded)
	}
	line("warnings %d  failures %d  largest message %d bytes", s.Warnings, s.Failures, s.MaxMessage)
	return ev
}

func countList(m map[string]int) string {
	if len(m) == 0 {
		return "none"
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s=%d", k, m[k])
	}
	return strings.Join(parts, " ")
}

func bracket(s string) string {
	if s == "" {
		return ""
	}
	return "(" + s + ")"
}
