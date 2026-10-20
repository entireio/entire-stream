// TEMPORARY STOPGAP until the real CLI sender exists.
//
// With --forward-api, acp-debug-server translates the ACP session/updates an
// observer (entire stream) posts into entire-api's v0 live-session events
// (stream-protocol records, github.com/entireio/cli transcript "Record wire
// format v1") and POSTs them, so entire.io's live viewer can show a real
// session today. Only observer (read-only) sessions are forwarded. The
// observer only learns each session's live link or failure, from the
// HeaderForwardStatus response header, and prints it. A forwarding failure
// never affects the debug server, its viewers or the observer: it is logged
// and that session stops being forwarded. Delete this file and
// forward_send.go (and streamobserver/forward_status.go) once the CLI sends
// these events itself.

package acpdebug

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// HeaderForwardStatus carries a session's forward status ("live: <link>" or
// "failed: <reason>") on the responses to its observer's POSTs, so the
// observer can print the live link (streamobserver/forward_status.go).
const HeaderForwardStatus = "Entire-Forward-Status"

// HeaderForwardList carries the repo's live-session list in entire.io
// (<web>/<forge>/<project>/<repo>/live) on the initialize response, so the
// observer can print it before any session starts.
const HeaderForwardList = "Entire-Forward-List"

// ForwardOptions configures the temporary record forwarder.
type ForwardOptions struct {
	API    string // entire-api base URL, e.g. http://localhost:8082
	RepoID string // the repo's id in entire-api, a ULID
	Token  string // bearer token
	// ViewerBase, when set, is printed before the session ID as each
	// session's live link, e.g. http://localhost:5173/forge/project/repo/live/.
	ViewerBase string
	Out        io.Writer // log lines; nil discards them
	// LoginContext is the entire login context the token came from, named
	// in the hint to refresh it.
	LoginContext string
	Client       *http.Client
}

const (
	forwardDelay        = 250 * time.Millisecond
	forwardFinalTimeout = 2 * time.Second
	forwardAgent        = "Claude Code" // when the observer named no agent
	// hooksAgent is the observer's name for Claude sessions it reads from
	// transcripts. Their model is known only from the first assistant
	// record, and session.open can't change later, so the open is held
	// until then: at most maxHeld events, and never past the first turn's
	// end or the session's.
	hooksAgent          = "Claude Code (hooks)"
	maxHeld             = 64
	forwardCLIVersion   = "acp-forward"
	maxForwardText      = 256 << 10 // per text, tool output or tool input
	forwardTSLayout     = "2006-01-02T15:04:05.000Z07:00"
	fwdUser             = "user"
	fwdAssistant        = "assistant"
	fwdRecords          = "records"
	fwdContent          = "content"
	methodSessionUpdate = "session/update"
	methodSessionClose  = "session/close"
	fwdResult           = "result"
	updUserChunk        = "user_message_chunk"
	updAgentChunk       = "agent_message_chunk"
	updSubagentSpawned  = "subagent_spawned"
)

// streamSessionID is entire-api's bound on a session ID.
var streamSessionID = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

// forwarder holds one forwarded session per observed ACP session.
type forwarder struct {
	opts  ForwardOptions
	now   func() time.Time
	delay time.Duration

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	outMu  sync.Mutex

	mu       sync.Mutex
	sessions map[string]*fwdSession
	parents  map[string]string // child session → parent, from subagent_spawned
	skipped  map[string]bool   // session IDs entire-api would refuse, warned once

	// onStatus reports a session's forward status (its live link, or
	// "failed: ..."); the server shows it in /debug/sessions. It must not
	// call back into the forwarder.
	onStatus func(sessionID, status string)
	// authErr is set once entire-api refuses the token: forwarding stops
	// for the whole process.
	authMu  sync.Mutex
	authErr string
}

func newForwarder(opts ForwardOptions) *forwarder {
	if opts.Client == nil {
		opts.Client = &http.Client{Timeout: 30 * time.Second}
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &forwarder{
		opts: opts, now: time.Now, delay: forwardDelay, ctx: ctx, cancel: cancel,
		sessions: map[string]*fwdSession{}, parents: map[string]string{}, skipped: map[string]bool{},
	}
}

func (f *forwarder) logf(format string, args ...any) {
	if f.opts.Out == nil {
		return
	}
	f.outMu.Lock()
	defer f.outMu.Unlock()
	fmt.Fprintf(f.opts.Out, "acp-forward (temporary stopgap): "+format+"\n", args...)
}

func (f *forwarder) status(sessionID, status string) {
	if f.onStatus != nil {
		f.onStatus(sessionID, status)
	}
}

// authFailed returns why entire-api refused the token, or "".
func (f *forwarder) authFailed() string {
	f.authMu.Lock()
	defer f.authMu.Unlock()
	return f.authErr
}

// failAuth stops forwarding for the whole process, saying so once.
func (f *forwarder) failAuth(why string) {
	f.authMu.Lock()
	first := f.authErr == ""
	if first {
		f.authErr = why
	}
	f.authMu.Unlock()
	if first {
		f.logf("entire-api refused the token (%s); forwarding stopped. Refresh with `entire auth token --context %s` and restart the debug server.",
			why, firstNonEmpty(f.opts.LoginContext, "<context>"))
	}
}

// observe takes one message connection conn posted for sessID. Only
// session/update and session/close matter.
func (f *forwarder) observe(conn, sessID string, m message) {
	defer func() {
		if r := recover(); r != nil {
			f.logf("session %s: forwarder panic, ignored: %v", sessID, r)
		}
	}()
	if sessID == "" || (m.Method != methodSessionUpdate && m.Method != methodSessionClose) {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	fs := f.sessions[sessID]
	if m.Method == methodSessionClose {
		if fs != nil {
			fs.close("ended")
			delete(f.sessions, sessID)
		}
		return
	}
	_, u, ok := parseUpdate(m.Params)
	if !ok {
		return
	}
	if u.Kind == updSubagentSpawned && u.SubagentSessionID != "" {
		f.parents[u.SubagentSessionID] = sessID
	}
	if fs == nil {
		// Only an observer's sessions: it announces each read-only.
		if !observerReadOnly(u) {
			return
		}
		if !streamSessionID.MatchString(sessID) {
			if !f.skipped[sessID] {
				f.skipped[sessID] = true
				f.logf("session %q not forwarded: entire-api needs an ID matching %s", oneLine(sessID), streamSessionID)
			}
			return
		}
		fs = &fwdSession{
			f: f, id: sessID, conn: conn, agent: forwardAgent, parent: f.parents[sessID],
			known: map[string]bool{}, toolMsg: map[string]string{}, resulted: map[string]bool{},
		}
		f.sessions[sessID] = fs
		delete(f.parents, sessID)
	}
	fs.emit(fs.mapUpdate(u), false)
}

// connGone closes the sessions of a connection that sent DELETE (the
// observer exited) as detached: the agent may go on, unobserved.
func (f *forwarder) connGone(conn string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for id, fs := range f.sessions {
		if fs.conn == conn {
			fs.close("detached")
			delete(f.sessions, id)
		}
	}
}

// close ends every forwarded session as detached and waits briefly for the
// senders to deliver it.
func (f *forwarder) close() {
	f.mu.Lock()
	for id, fs := range f.sessions {
		fs.close("detached")
		delete(f.sessions, id)
	}
	f.mu.Unlock()
	f.cancel()
	f.wg.Wait()
}

func observerReadOnly(u update) bool {
	var e struct {
		Observer *struct {
			ReadOnly bool `json:"readOnly"`
		} `json:"observer"`
	}
	return u.Kind == kindSessionInfo && json.Unmarshal(u.Meta["entire"], &e) == nil && e.Observer != nil && e.Observer.ReadOnly
}

// fwdSession maps one ACP session's updates onto one entire-api stream.
type fwdSession struct {
	f                    *forwarder
	id                   string
	conn                 string // the observer's connection
	agent, model, parent string

	snd    *liveSender // nil until the first event opens the stream
	held   []fwdEvent  // events waiting for the model, before the open
	seq    int64
	closed bool

	// Mapping state.
	cur, curRole string          // the message chunks continue
	derived      int             // derived message IDs handed out
	known        map[string]bool // IDs created with a message record
	toolMsg      map[string]string
	resulted     map[string]bool
	turnOpen     bool
	content      bool // records were sent: a later replay is a copy
	replaying    bool
	replayDup    bool
}

// fwdEvent is one upstream event before it is numbered.
type fwdEvent struct {
	kind string
	body map[string]any
}

// entireMeta is the part of _meta.entire the mapping reads.
type entireMeta struct {
	EntryID  string          `json:"entryId"`
	RecordID string          `json:"recordId"`
	Preview  json.RawMessage `json:"preview"`
	Drop     []string        `json:"drop"`
	TurnEnd  *struct {
		StopReason string `json:"stopReason"`
	} `json:"turnEnd"`
	Agent *struct {
		Initialize struct {
			AgentInfo struct {
				Name string `json:"name"`
			} `json:"agentInfo"`
		} `json:"initialize"`
		Session struct {
			Models struct {
				CurrentModelID string `json:"currentModelId"`
			} `json:"models"`
		} `json:"session"`
	} `json:"agent"`
}

// mapUpdate translates one ACP update into stream events (see the table in
// the stopgap's task description: chunks become message/append, tool calls
// tool_use blocks, their completion a result, turnEnd turn.end, drop drop).
// Previews, thoughts, subagent announcements, permissions and anything else
// map to nothing.
func (fs *fwdSession) mapUpdate(u update) []fwdEvent {
	var e entireMeta
	if len(u.Meta["entire"]) > 0 && json.Unmarshal(u.Meta["entire"], &e) != nil {
		e = entireMeta{} // unreadable metadata: map the update without it
	}
	if len(e.Preview) > 0 {
		return nil
	}
	// A replay of history this session already sent (the observer
	// restarted) is a copy: skip it, as the debug server's tracker does.
	if state := replayState(u); state != "" {
		fs.replaying = state == "start" //nolint:goconst // the replay marker's state
		fs.replayDup = fs.replaying && fs.content
		return nil
	}
	if fs.replayDup {
		return nil
	}
	ts := fs.f.now().UTC().Format(forwardTSLayout)
	id := firstNonEmpty(e.EntryID, e.RecordID)

	switch u.Kind {
	case updUserChunk:
		return fs.text(fwdUser, id, chunkText(u.Content), ts)
	case updAgentChunk:
		return fs.text(fwdAssistant, id, chunkText(u.Content), ts)
	case updToolCall:
		if u.ToolCallID == "" || fs.toolMsg[u.ToolCallID] != "" {
			return nil
		}
		block := map[string]any{"type": "tool_use", "id": u.ToolCallID, "name": firstNonEmpty(u.Title, u.toolName(), "tool"), "input": toolInput(u.RawInput)}
		var rec map[string]any
		if fs.curRole == fwdAssistant {
			rec = map[string]any{"op": "append", "id": fs.cur, "ts": ts, fwdContent: []any{block}}
		} else {
			rec = fs.newMessage(fwdAssistant, id, ts, block)
		}
		fs.toolMsg[u.ToolCallID] = fs.cur
		return records(rec)
	case updToolCallUpdate:
		msg := fs.toolMsg[u.ToolCallID]
		if msg == "" || fs.resulted[u.ToolCallID] || (u.Status != callCompleted && u.Status != callFailed) {
			return nil
		}
		fs.resulted[u.ToolCallID] = true
		status := "success"
		if u.Status == callFailed {
			status = "error" //nolint:goconst // the record format's result status
		}
		return records(map[string]any{"op": fwdResult, "id": msg, "toolUseId": u.ToolCallID,
			fwdResult: map[string]any{"output": toolOutput(u), "status": status}})
	case kindSessionInfo:
		var out []fwdEvent
		if e.Agent != nil {
			if n := strings.TrimSpace(e.Agent.Initialize.AgentInfo.Name); n != "" {
				fs.agent = n
			}
			if m := e.Agent.Session.Models.CurrentModelID; m != "" {
				fs.model = m
			}
		}
		var drops []map[string]any
		for _, d := range e.Drop {
			if fs.known[d] {
				drops = append(drops, map[string]any{"op": "drop", "id": d})
				if d == fs.cur {
					fs.cur, fs.curRole = "", ""
				}
			}
		}
		if len(drops) > 0 {
			out = append(out, records(drops...)...)
		}
		if e.TurnEnd != nil {
			fs.cur, fs.curRole, fs.turnOpen = "", "", false
			out = append(out, fwdEvent{"turn.end", map[string]any{"stopReason": firstNonEmpty(e.TurnEnd.StopReason, "end_turn")}})
		}
		return out
	}
	return nil
}

// text maps a message chunk: a new ID (or role) starts a message, the same
// ID or no ID continues the current one with a text block.
func (fs *fwdSession) text(role, id, text, ts string) []fwdEvent {
	if text == "" {
		return nil
	}
	block := map[string]any{"type": contentText, contentText: text}
	if fs.curRole == role && (id == "" || id == fs.cur) {
		return records(map[string]any{"op": "append", "id": fs.cur, "ts": ts, fwdContent: []any{block}})
	}
	var out []fwdEvent
	if role == fwdUser && !fs.turnOpen && !fs.replaying {
		fs.turnOpen = true
		out = append(out, fwdEvent{"turn.start", map[string]any{"by": "local"}})
	}
	return append(out, records(fs.newMessage(role, id, ts, block))...)
}

// newMessage makes id (or a derived ID) the current message.
func (fs *fwdSession) newMessage(role, id, ts string, block map[string]any) map[string]any {
	if id == "" {
		fs.derived++
		id = fmt.Sprintf("%c%d", role[0], fs.derived) // u<n>, a<n>
	}
	fs.cur, fs.curRole, fs.known[id] = id, role, true
	return map[string]any{"op": "message", "id": id, "role": role, "ts": ts, fwdContent: []any{block}}
}

func records(recs ...map[string]any) []fwdEvent {
	return []fwdEvent{{fwdRecords, map[string]any{fwdRecords: recs}}}
}

// emit numbers events and queues them, opening the stream first.
func (fs *fwdSession) emit(events []fwdEvent, last bool) {
	if fs.closed {
		return
	}
	if fs.snd == nil {
		events = append(fs.held, events...)
		fs.held = nil
		if !last && fs.model == "" && fs.agent == hooksAgent && len(events) < maxHeld && !hasTurnEnd(events) {
			fs.held = events
			return
		}
	}
	if len(events) == 0 {
		return
	}
	f := fs.f
	if fs.snd == nil {
		if why := f.authFailed(); why != "" {
			fs.closed = true
			f.status(fs.id, "failed: entire-api refused the token ("+why+")")
			return
		}
		streamID, err := newULID(f.now(), rand.Reader)
		if err != nil {
			f.logf("session %s not forwarded: %v", fs.id, err)
			f.status(fs.id, "failed: "+err.Error())
			fs.closed = true
			return
		}
		u := fmt.Sprintf("%s/api/v0/repos/%s/stream/sessions/%s/streams/%s/events",
			strings.TrimRight(f.opts.API, "/"), url.PathEscape(f.opts.RepoID), url.PathEscape(fs.id), streamID)
		id := fs.id
		fs.snd = newLiveSender(f.opts.Client, u, f.opts.Token, f.delay, func(format string, args ...any) {
			f.logf("session %s: "+format, append([]any{id}, args...)...)
		}, func(why string, auth bool) {
			if auth {
				f.failAuth(why)
				f.status(id, "failed: entire-api refused the token ("+why+")")
				return
			}
			f.logf("session %s: forwarding stopped: %s", id, why)
			f.status(id, "failed: "+why)
		})
		f.wg.Add(1)
		go func() {
			defer f.wg.Done()
			fs.snd.run(f.ctx, forwardFinalTimeout)
		}()
		// The agent's own name, as the CLI sends it: "Claude Code", not the
		// observer's "Claude Code (hooks)", so entire.io shows its badge.
		agent, _, _ := strings.Cut(fs.agent, " (")
		open := map[string]any{"agent": agent, "cliVersion": forwardCLIVersion}
		if fs.model != "" {
			open["model"] = fs.model
		}
		if fs.parent != "" {
			open["parentSessionId"] = fs.parent
		}
		events = append([]fwdEvent{{"session.open", open}}, events...)
		live := "session " + fs.id + " on stream " + streamID
		if f.opts.ViewerBase != "" {
			live = f.opts.ViewerBase + fs.id
		}
		f.logf("live: %s", live)
		f.status(fs.id, "live: "+live)
	}
	ts := f.now().UTC().Format(forwardTSLayout)
	raws := make([]json.RawMessage, 0, len(events))
	for _, e := range events {
		fs.seq++
		raw, err := json.Marshal(map[string]any{"seq": fs.seq, "ts": ts, "kind": e.kind, "body": e.body})
		if err != nil {
			f.logf("session %s: encode %s: %v; forwarding stopped", fs.id, e.kind, err)
			fs.closed = true
			fs.snd.enqueue(true)
			return
		}
		raws = append(raws, raw)
		if e.kind == fwdRecords {
			fs.content = true
		}
	}
	fs.snd.enqueue(last, raws...)
}

// close sends session.close, last, once; a session that never sent anything
// sends nothing.
func (fs *fwdSession) close(reason string) {
	if fs.snd == nil && len(fs.held) == 0 {
		fs.closed = true
		return
	}
	fs.emit([]fwdEvent{{"session.close", map[string]any{"reason": reason}}}, true)
	fs.closed = true
}

func hasTurnEnd(events []fwdEvent) bool {
	for _, e := range events {
		if e.kind == "turn.end" {
			return true
		}
	}
	return false
}

// chunkText is a text content block's text; other blocks carry none.
func chunkText(raw json.RawMessage) string {
	var b struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if json.Unmarshal(raw, &b) != nil || b.Type != contentText {
		return ""
	}
	return truncateText(b.Text)
}

// toolOutput is a finished tool call's output: the text of its content,
// else its rawOutput.
func toolOutput(u update) string {
	var items []struct {
		Content struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	var parts []string
	if json.Unmarshal(u.Content, &items) == nil {
		for _, it := range items {
			if it.Content.Type == contentText && it.Content.Text != "" {
				parts = append(parts, it.Content.Text)
			}
		}
	}
	if len(parts) == 0 && len(u.RawOutput) > 0 {
		var s string
		if json.Unmarshal(u.RawOutput, &s) == nil {
			parts = append(parts, s)
		} else {
			parts = append(parts, string(u.RawOutput))
		}
	}
	return truncateText(strings.Join(parts, "\n"))
}

// toolInput is a tool call's rawInput, bounded: entire-api refuses a record
// over 1 MiB and any body that is not valid UTF-8.
func toolInput(raw json.RawMessage) any {
	switch {
	case len(raw) == 0 || string(raw) == "null":
		return map[string]any{}
	case len(raw) > maxForwardText || !utf8.Valid(raw):
		return map[string]any{"omitted": "input over 256 KiB or not UTF-8"}
	}
	return raw
}

func truncateText(s string) string {
	if len(s) <= maxForwardText {
		return s
	}
	return strings.ToValidUTF8(s[:maxForwardText], "") + "\n[truncated by acp-forward]"
}
