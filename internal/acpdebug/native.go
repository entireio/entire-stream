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

// errNoStreamMeta reports a session/new without stream metadata: an
// ordinary session, not an observation.
var errNoStreamMeta = errors.New("no stream metadata")

// parseStreamMeta returns session/new's stream metadata, errNoStreamMeta when
// there is none, or an error when it is present but unusable.
func parseStreamMeta(params json.RawMessage) (*streamMeta, error) {
	var p struct {
		Meta struct {
			Entire struct {
				Stream *streamMeta `json:"stream"`
			} `json:"entire"`
		} `json:"_meta"`
	}
	if err := json.Unmarshal(params, &p); err != nil || p.Meta.Entire.Stream == nil {
		return nil, errNoStreamMeta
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
	if m.Method != methodSessionUpdate {
		return nativeRecord{}, false
	}
	_, u, ok := parseUpdate(m.Params)
	if !ok || u.Kind != updSessionInfo || len(u.Meta["entire"]) == 0 {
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
	decodeLenient(raw, &m) // built by the emitter: always a valid message
	ev, targets := s.trk.observeForward(c, m, raw, sessID)
	e := entry{Time: time.Now(), Dir: dirIn, HTTP: "native", Conn: c.Conn, Session: s.trk.label(sessID),
		Who: s.trk.agentLabel(sessID), Via: c.Who.Label, Msg: raw, Note: fmt.Sprintf("projected from native #%d", seq), Events: ev}
	if n := s.forward(targets, raw); n > 0 {
		e.Events = append(e.Events, fmt.Sprintf("%s forwarded live to %d participant(s)", markResume, n))
	}
	s.log.log(e)
}

// ACP protocol names used by the projection.
const (
	jsonrpcVersion      = "2.0"
	methodSessionUpdate = "session/update"
	updSessionInfo      = "session_info_update"
	updUserChunk        = "user_message_chunk"
	updAgentChunk       = "agent_message_chunk"
	updThoughtChunk     = "agent_thought_chunk"
	updToolCall         = "tool_call"
	updToolCallUpdate   = "tool_call_update"
	toolContentKind     = "content"
	methodCodexError    = "error"
	statusInProgress    = "in_progress"
	fieldStopReason     = "stopReason"
	fieldMessage        = "message"
	fieldStatus         = "status"
	blockImage          = "image"
	stopReasonError     = "error"
	fieldError          = "error"
)

// Values the parsers project, by meaning.
const (
	statusCompleted = "completed"
	statusFailed    = "failed"
	levelInfo       = "info"
	levelWarning    = "warning"
	levelError      = "error"
	roleUser        = "user"
	roleAssistant   = "assistant"
	blockText       = "text"
	toolKindOther   = "other"
)

// acpUpdate is the subset of ACP session updates the parsers project.
type acpUpdate struct {
	Kind       string     `json:"sessionUpdate"`
	MessageID  string     `json:"messageId,omitempty"`
	Content    any        `json:"content,omitempty"`
	ToolCallID string     `json:"toolCallId,omitempty"`
	Title      string     `json:"title,omitempty"`
	ToolKind   string     `json:"kind,omitempty"`
	Status     string     `json:"status,omitempty"`
	RawInput   any        `json:"rawInput,omitempty"`
	RawOutput  any        `json:"rawOutput,omitempty"`
	Meta       *metaBlock `json:"_meta,omitempty"`
}

// metaBlock is an update's _meta with Entire's namespace.
type metaBlock struct {
	Entire map[string]any `json:"entire"`
}

type textContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// toolContent is ACP tool-call content wrapping a block.
type toolContent struct {
	Type    string      `json:"type"`
	Content textContent `json:"content"`
}

type rpcUpdate struct {
	JSONRPC string          `json:"jsonrpc"`
	Method  string          `json:"method"`
	Params  rpcUpdateParams `json:"params"`
}

type rpcUpdateParams struct {
	SessionID string    `json:"sessionId"`
	Update    acpUpdate `json:"update"`
}

func updateMessage(sessID string, u acpUpdate) []byte {
	return encodeJSON(rpcUpdate{JSONRPC: jsonrpcVersion, Method: methodSessionUpdate, Params: rpcUpdateParams{SessionID: sessID, Update: u}})
}

// encodeJSON marshals values built here from JSON-decoded or plain data,
// which cannot fail to encode; a failure would yield "null", never a panic.
func encodeJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		return []byte("null")
	}
	return b
}

// decodeLenient fills v from b as far as it can. Native payloads are read
// field by field: a missing or malformed optional field stays zero, and
// fields a record cannot do without are checked by the caller.
func decodeLenient(b []byte, v any) {
	_ = json.Unmarshal(b, v) //nolint:errcheck // lenient by design: see the comment above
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

func (e *emitter) update(u acpUpdate) {
	e.out = append(e.out, updateMessage(e.sessID, u))
}

// event emits a session_info_update with _meta.entire.<name>.
func (e *emitter) event(name string, v any) {
	e.update(acpUpdate{Kind: updSessionInfo, Meta: &metaBlock{Entire: map[string]any{name: v}}})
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
	e.update(acpUpdate{Kind: updUserChunk, MessageID: id, Content: textBlock(text)})
	ts, approx := e.timestamp(sourceTS)
	e.st.appendText(roleUser, id, text, ts, approx)
}

func (e *emitter) agentText(id, text, sourceTS string) {
	if text == "" {
		return
	}
	e.update(acpUpdate{Kind: updAgentChunk, MessageID: id, Content: textBlock(text)})
	ts, approx := e.timestamp(sourceTS)
	e.st.appendText(roleAssistant, id, text, ts, approx)
}

func (e *emitter) thought(text string) {
	if strings.TrimSpace(text) != "" {
		e.update(acpUpdate{Kind: updThoughtChunk, Content: textBlock(text)})
	}
}

// toolStart announces a tool call. name is the provider's tool name, kind
// the ACP tool kind.
func (e *emitter) toolStart(id, name, title, kind string, input any, sourceTS string) {
	e.update(acpUpdate{Kind: updToolCall, ToolCallID: id, Title: title, ToolKind: kind, Status: statusInProgress,
		RawInput: input, Meta: &metaBlock{Entire: map[string]any{"toolName": name}}})
	ts, approx := e.timestamp(sourceTS)
	e.st.addTool(id, name, input, ts, approx)
}

// toolEnd settles a tool call: status is statusCompleted or statusFailed.
func (e *emitter) toolEnd(id, status, output string, rawOutput any) {
	u := acpUpdate{Kind: updToolCallUpdate, ToolCallID: id, Status: status, RawOutput: rawOutput}
	if output != "" {
		u.Content = []toolContent{{Type: toolContentKind, Content: textBlock(output)}}
	}
	e.update(u)
	e.st.endTool(id, status, output)
}

// turnEnd closes the turn the way acp-chat does: a prompt result for the
// tracker, then a turnEnd event for viewers.
func (e *emitter) turnEnd(stopReason, errMsg string) {
	e.out = append(e.out, encodeJSON(struct {
		JSONRPC string            `json:"jsonrpc"`
		ID      string            `json:"id"`
		Result  map[string]string `json:"result"`
	}{jsonrpcVersion, fmt.Sprintf("native-turn-%d", e.seq), map[string]string{fieldStopReason: stopReason}}))
	end := map[string]any{fieldStopReason: stopReason}
	if errMsg != "" {
		end[fieldError] = map[string]any{fieldMessage: errMsg}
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
	e.event("streamNotice", map[string]any{"level": level, blockText: text})
	mark := markInfo
	if level != levelInfo {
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
	e.notice(levelWarning, "unsupported "+what+" (kept in the raw log, not rendered)")
}

// rpcErrorResponse is a JSON-RPC error answer to request id.
func rpcErrorResponse(id json.RawMessage, code int, msg string) []byte {
	return encodeJSON(struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Error   struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}{JSONRPC: jsonrpcVersion, ID: id, Error: struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}{code, msg}})
}

func textBlock(text string) textContent { return textContent{Type: blockText, Text: text} }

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
	if n == 0 || st.sample[n-1].Role != roleAssistant {
		if n >= sampleLimit {
			return
		}
		st.sample = append(st.sample, &sampleMessage{ID: "tools-" + id, Role: roleAssistant, Timestamp: ts, TimestampApproximate: approx})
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
	if status == statusFailed {
		t.Result = &sampleToolResult{Type: fieldError, Error: output}
	} else {
		t.Result = &sampleToolResult{Type: blockText, Output: output}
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
	b, err := json.MarshalIndent(struct {
		SessionID       string           `json:"sessionId"`
		Agent           string           `json:"agent"`
		SourceSessionID string           `json:"sourceSessionId"`
		Messages        []*sampleMessage `json:"messages"`
	}{id, st.meta.Provider, st.meta.SourceSessionID, st.sample}, "", "  ")
	st.mu.Unlock()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(b) //nolint:errcheck // nothing to do if the client went away
}

// observationStarted names the observed agent for the log and the viewer's
// footer, the way a mirroring client's _meta.entire.agent event does.
func (s *Server) observationStarted(c call, sessID string, meta *streamMeta, cwd string) {
	b := updateMessage(sessID, acpUpdate{Kind: updSessionInfo, Meta: &metaBlock{Entire: map[string]any{
		"agent": map[string]any{"initialize": map[string]any{"agentInfo": map[string]any{"name": meta.Provider, "version": meta.SourceVersion}},
			"sessionParams": map[string]any{"cwd": cwd}},
		"streamNotice": map[string]any{"level": levelInfo, blockText: fmt.Sprintf("read-only observation of %s session %s; new turns only", meta.Provider, meta.SourceSessionID)},
	}}})
	s.project(c, sessID, b, 0)
}
