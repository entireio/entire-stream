package acpdebug

// Native stream ingestion (docs/specs/acp-session-ingestion.md): an
// observer (entire-stream) creates a read-only observation session with
// session/new _meta.entire.stream, then posts each native provider record in
// a session_info_update's _meta.entire.stream. The server validates the
// envelope and parses the record into ordinary ACP updates (text, tool calls,
// turn ends), which go through the tracker and to viewers like any agent's.
// The envelope itself is logged but neither recorded nor forwarded.

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	// nativeStreamVersion is advertised at initialize as
	// agentCapabilities._meta.entire.nativeStreamVersion.
	nativeStreamVersion = 1
	// maxNativeRecord bounds one native record's payload; larger ones are
	// refused with 413 so the observer reports an incomplete stream.
	maxNativeRecord = 4 << 20
)

// streamMeta is session/new params._meta.entire.stream.
type streamMeta struct {
	Version         int    `json:"version"`
	Provider        string `json:"provider"`
	SourceSessionID string `json:"sourceSessionId"`
	SourceVersion   string `json:"sourceVersion,omitempty"`
	Boundary        string `json:"boundary,omitempty"`
	ReadOnly        bool   `json:"readOnly"`
}

// nativeKinds lists the record kinds each provider may send.
var nativeKinds = map[string]map[string]bool{
	"codex":  {"codex.notification": true, "codex.serverRequest": true},
	"claude": {"claude.transcript": true, "claude.hook": true},
}

// parseStreamMeta returns session/new's stream metadata: nil when absent, an
// error when present but unusable.
func parseStreamMeta(params json.RawMessage) (*streamMeta, error) {
	var p struct {
		Meta struct {
			Entire struct {
				Stream *streamMeta `json:"stream"`
			} `json:"entire"`
		} `json:"_meta"`
	}
	if err := json.Unmarshal(params, &p); err != nil || p.Meta.Entire.Stream == nil {
		return nil, nil //nolint:nilerr // unparsable or absent metadata: an ordinary session
	}
	m := p.Meta.Entire.Stream
	switch {
	case m.Version != nativeStreamVersion:
		return nil, fmt.Errorf("unsupported native stream version %d (this server supports %d)", m.Version, nativeStreamVersion)
	case nativeKinds[m.Provider] == nil:
		return nil, fmt.Errorf("unsupported provider %q", m.Provider)
	case m.SourceSessionID == "":
		return nil, errors.New("missing sourceSessionId")
	}
	m.ReadOnly = true // observation sessions are always read-only here
	return m, nil
}

// nativeRecord is one session_info_update._meta.entire.stream envelope.
type nativeRecord struct {
	Version    int             `json:"version"`
	Seq        int64           `json:"seq"`
	ObservedAt string          `json:"observedAt"`
	Kind       string          `json:"kind"`
	Payload    json.RawMessage `json:"payload"`
}

// nativeOf returns the native record a session/update carries, if any.
func nativeOf(m message) (nativeRecord, bool) {
	if m.Method != "session/update" {
		return nativeRecord{}, false
	}
	_, u, ok := parseUpdate(m.Params)
	if !ok || u.Kind != "session_info_update" || len(u.Meta["entire"]) == 0 {
		return nativeRecord{}, false
	}
	var e struct {
		Stream *nativeRecord `json:"stream"`
	}
	if json.Unmarshal(u.Meta["entire"], &e) != nil || e.Stream == nil {
		return nativeRecord{}, false
	}
	return *e.Stream, true
}

// validateNative checks a native record before the POST is accepted. It
// returns the HTTP status and reason to refuse it with, or 0.
func (s *Server) validateNative(c call, sessID string, rec nativeRecord) (int, string) {
	meta, owner, known := s.trk.streamOf(sessID)
	switch {
	case sessID == "" || !known:
		return http.StatusNotFound, fmt.Sprintf("native record for unknown session %q", sessID)
	case meta == nil:
		return http.StatusBadRequest, fmt.Sprintf("session %s is not an observation session (create it with session/new _meta.entire.stream)", sessID)
	case c.Conn != owner:
		return http.StatusForbidden, fmt.Sprintf("only the connection that created observation session %s may post its records", sessID)
	case rec.Version != nativeStreamVersion:
		return http.StatusBadRequest, fmt.Sprintf("unsupported native record version %d", rec.Version)
	case !nativeKinds[meta.Provider][rec.Kind]:
		return http.StatusBadRequest, fmt.Sprintf("record kind %q is not valid for provider %s", rec.Kind, meta.Provider)
	case rec.Seq <= 0:
		return http.StatusBadRequest, "record seq must start at 1"
	case len(rec.Payload) > maxNativeRecord:
		return http.StatusRequestEntityTooLarge, fmt.Sprintf("native record of %d bytes exceeds %d", len(rec.Payload), maxNativeRecord)
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(rec.Payload, &obj) != nil {
		return http.StatusBadRequest, "native record payload must be a JSON object"
	}
	return 0, ""
}

// nativeState is the parser state of one observation session.
type nativeState struct {
	mu      sync.Mutex
	meta    streamMeta
	lastSeq int64
	parse   func(e *emitter, rec nativeRecord) // the provider parser
	codex   codexParser
	claude  claudeParser
	sample  []*sampleMessage // Entire TranscriptMessage-shaped projection
	tools   map[string]*sampleTool
	notices map[string]bool // unsupported shapes already reported
}

func newNativeState(meta streamMeta) *nativeState {
	st := &nativeState{meta: meta, tools: map[string]*sampleTool{}, notices: map[string]bool{}}
	switch meta.Provider {
	case "codex":
		st.codex = newCodexParser(meta.SourceSessionID)
		st.parse = st.codex.handle
	case "claude":
		st.claude = newClaudeParser(meta.SourceSessionID)
		st.parse = st.claude.handle
	}
	return st
}

// native returns the parser state for an observation session.
func (s *Server) native(sessID string) *nativeState {
	s.nativeMu.Lock()
	defer s.nativeMu.Unlock()
	return s.natives[sessID]
}

// ingestNative parses one accepted native record and feeds what it projects
// through the tracker to the session's viewers.
func (s *Server) ingestNative(r *http.Request, c call, sessID string, raw []byte, rec nativeRecord, notes string) {
	st := s.native(sessID)
	e := s.inboundAs(r, c.Who, raw, "", notes)
	e.Session = s.trk.label(sessID)
	if st == nil { // validated, so only a server restart mid-stream gets here
		e.Events = append(e.Events, markWarn+" native record for a session without parser state; ignored")
		s.log.log(e)
		return
	}
	st.mu.Lock()
	em := &emitter{sessID: sessID, st: st, seq: rec.Seq, observedAt: rec.ObservedAt}
	if st.lastSeq != 0 && rec.Seq != st.lastSeq+1 {
		em.notice("warning", fmt.Sprintf("native record seq %d follows %d: records may be missing", rec.Seq, st.lastSeq))
	}
	st.lastSeq = max(st.lastSeq, rec.Seq)
	st.parse(em, rec)
	st.mu.Unlock()

	e.Events = append(e.Events, fmt.Sprintf("%s native %s #%d → %d projected update(s)", markInfo, rec.Kind, rec.Seq, len(em.out)))
	e.Events = append(e.Events, em.diag...)
	s.log.log(e)
	for _, u := range em.out {
		s.project(c, sessID, u, rec.Seq)
	}
}

// project handles one parsed update as if the observed agent had sent it.
func (s *Server) project(c call, sessID string, raw []byte, seq int64) {
	var m message
	_ = json.Unmarshal(raw, &m)
	ev, targets := s.trk.observeForward(c, m, raw, sessID)
	e := entry{Time: time.Now(), Dir: dirIn, HTTP: "native", Conn: c.Conn, Session: s.trk.label(sessID),
		Who: s.trk.agentLabel(sessID), Via: c.Who.Label, Msg: raw, Note: fmt.Sprintf("projected from native #%d", seq), Events: ev}
	if n := s.forward(targets, raw); n > 0 {
		e.Events = append(e.Events, fmt.Sprintf("%s forwarded live to %d participant(s)", markResume, n))
	}
	s.log.log(e)
}

// emitter collects the ACP updates (and the sample) a native record yields.
type emitter struct {
	sessID     string
	st         *nativeState
	seq        int64
	observedAt string
	out        [][]byte
	diag       []string
}

func (e *emitter) update(u map[string]any) {
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": "session/update",
		"params": map[string]any{"sessionId": e.sessID, "update": u}})
	e.out = append(e.out, b)
}

// event emits a session_info_update with _meta.entire.<name>.
func (e *emitter) event(name string, v any) {
	e.update(map[string]any{"sessionUpdate": "session_info_update", "_meta": map[string]any{"entire": map[string]any{name: v}}})
}

// timestamp is the source time when known, else the observer's receive time
// (approx reports which).
func (e *emitter) timestamp(source string) (ts string, approx bool) {
	if source != "" {
		return source, false
	}
	return e.observedAt, true
}

func (e *emitter) userText(id, text, sourceTS string) {
	if text == "" {
		return
	}
	e.update(map[string]any{"sessionUpdate": "user_message_chunk", "messageId": id, "content": textBlock(text)})
	ts, approx := e.timestamp(sourceTS)
	e.st.appendText("user", id, text, ts, approx)
}

func (e *emitter) agentText(id, text, sourceTS string) {
	if text == "" {
		return
	}
	e.update(map[string]any{"sessionUpdate": "agent_message_chunk", "messageId": id, "content": textBlock(text)})
	ts, approx := e.timestamp(sourceTS)
	e.st.appendText("assistant", id, text, ts, approx)
}

func (e *emitter) thought(text string) {
	if strings.TrimSpace(text) != "" {
		e.update(map[string]any{"sessionUpdate": "agent_thought_chunk", "content": textBlock(text)})
	}
}

// toolStart announces a tool call. name is the provider's tool name, kind
// the ACP tool kind.
func (e *emitter) toolStart(id, name, title, kind string, input any, sourceTS string) {
	e.update(map[string]any{"sessionUpdate": "tool_call", "toolCallId": id, "title": title, "kind": kind,
		"status": "in_progress", "rawInput": input, "_meta": map[string]any{"entire": map[string]any{"toolName": name}}})
	ts, approx := e.timestamp(sourceTS)
	e.st.addTool(id, name, input, ts, approx)
}

// toolEnd settles a tool call: status is "completed" or "failed".
func (e *emitter) toolEnd(id, status, output string, rawOutput any) {
	u := map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": id, "status": status, "rawOutput": rawOutput}
	if output != "" {
		u["content"] = []any{map[string]any{"type": "content", "content": textBlock(output)}}
	}
	e.update(u)
	e.st.endTool(id, status, output)
}

// turnEnd closes the turn the way acp-chat does: a prompt result for the
// tracker, then a turnEnd event for viewers.
func (e *emitter) turnEnd(stopReason, errMsg string) {
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": fmt.Sprintf("native-turn-%d", e.seq), "result": map[string]any{"stopReason": stopReason}})
	e.out = append(e.out, b)
	end := map[string]any{"stopReason": stopReason}
	if errMsg != "" {
		end["error"] = map[string]any{"message": errMsg}
	}
	e.event("turnEnd", end)
}

// permission reports an observed approval question (read-only: the viewer
// shows it without answer buttons) and later its outcome.
func (e *emitter) permission(id, title, state, by string) {
	p := map[string]any{"state": state, "toolCallId": id, "toolCall": map[string]any{"toolCallId": id, "title": title}}
	if by != "" {
		p["by"] = by
	}
	e.event("permission", p)
}

// notice shows a diagnostic or lifecycle line in the viewer and the log.
func (e *emitter) notice(level, text string) {
	e.event("streamNotice", map[string]any{"level": level, "text": text})
	mark := markInfo
	if level != "info" {
		mark = markWarn
	}
	e.diag = append(e.diag, mark+" "+text)
}

// unsupported reports a native shape the parser does not render, once.
func (e *emitter) unsupported(what string) {
	if e.st.notices[what] {
		return
	}
	e.st.notices[what] = true
	e.notice("warning", "unsupported "+what+" (kept in the raw log, not rendered)")
}

func textBlock(text string) map[string]any { return map[string]any{"type": "text", "text": text} }

// ---- Entire TranscriptMessage-shaped sample ----

// sampleMessage matches the Entire UI's TranscriptMessage text/tool fields.
type sampleMessage struct {
	ID                   string        `json:"id"`
	Role                 string        `json:"role"`
	Content              string        `json:"content"`
	Timestamp            string        `json:"timestamp"`
	TimestampApproximate bool          `json:"timestampApproximate,omitempty"` // receive time: the source had none
	ToolCalls            []*sampleTool `json:"toolCalls,omitempty"`
}

type sampleTool struct {
	ID        string            `json:"id"`
	Name      string            `json:"name"`
	Input     any               `json:"input"`
	Timestamp string            `json:"timestamp"`
	Result    *sampleToolResult `json:"result,omitempty"`
}

type sampleToolResult struct {
	Type   string `json:"type"` // "text" or "error"
	Output string `json:"output,omitempty"`
	Error  string `json:"error,omitempty"`
}

// sampleLimit bounds the sample like the rest of the server's memory.
const sampleLimit = 5000

func (st *nativeState) appendText(role, id, text, ts string, approx bool) {
	if n := len(st.sample); n > 0 && st.sample[n-1].Role == role && st.sample[n-1].ID == id {
		st.sample[n-1].Content += text
		return
	}
	if len(st.sample) >= sampleLimit {
		return
	}
	st.sample = append(st.sample, &sampleMessage{ID: id, Role: role, Content: text, Timestamp: ts, TimestampApproximate: approx})
}

func (st *nativeState) addTool(id, name string, input any, ts string, approx bool) {
	n := len(st.sample)
	if n == 0 || st.sample[n-1].Role != "assistant" {
		if n >= sampleLimit {
			return
		}
		st.sample = append(st.sample, &sampleMessage{ID: "tools-" + id, Role: "assistant", Timestamp: ts, TimestampApproximate: approx})
		n++
	}
	if input == nil {
		input = map[string]any{}
	}
	t := &sampleTool{ID: id, Name: name, Input: input, Timestamp: ts}
	st.sample[n-1].ToolCalls = append(st.sample[n-1].ToolCalls, t)
	st.tools[id] = t
}

func (st *nativeState) endTool(id, status, output string) {
	t := st.tools[id]
	if t == nil {
		return
	}
	if status == "failed" {
		t.Result = &sampleToolResult{Type: "error", Error: output}
	} else {
		t.Result = &sampleToolResult{Type: "text", Output: output}
	}
}

// handleTranscript serves GET /debug/transcript?session=ID: the observation
// session as Entire TranscriptMessage objects (text and tool calls).
func (s *Server) handleTranscript(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("session")
	st := s.native(id)
	if st == nil {
		http.Error(w, "no observation session with that id", http.StatusNotFound)
		return
	}
	st.mu.Lock()
	b, err := json.MarshalIndent(map[string]any{
		"sessionId": id, "agent": st.meta.Provider, "sourceSessionId": st.meta.SourceSessionID, "messages": st.sample,
	}, "", "  ")
	st.mu.Unlock()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}

// observationStarted names the observed agent for the log and the viewer's
// footer, the way a mirroring client's _meta.entire.agent event does.
func (s *Server) observationStarted(c call, sessID string, meta *streamMeta, cwd string) {
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
		"sessionId": sessID, "update": map[string]any{"sessionUpdate": "session_info_update", "_meta": map[string]any{"entire": map[string]any{
			"agent": map[string]any{"initialize": map[string]any{"agentInfo": map[string]any{"name": meta.Provider, "version": meta.SourceVersion}},
				"sessionParams": map[string]any{"cwd": cwd}},
			"streamNotice": map[string]any{"level": "info", "text": fmt.Sprintf("read-only observation of %s session %s; new turns only", meta.Provider, meta.SourceSessionID)},
		}}}}})
	s.project(c, sessID, b, 0)
}
