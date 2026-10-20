// Package acpdebug implements a local debug server for the ACP Streamable
// HTTP transport (https://agentclientprotocol.com/rfds/streamable-http-websocket-transport).
//
// It logs every message it receives, tracks each session's lifecycle (turns,
// tool calls, subagents, resumes, who made each call) and replies just enough
// for a spec-following client to run initialize → session/new →
// session/prompt, and to load, resume, list and close sessions. It never
// rejects a request: spec violations are logged as notes instead, since the
// point is to see what a client actually sends.
package acpdebug

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	methodRequestPermission = "session/request_permission"
	jsonRPCVersion          = "2.0"
	headerConnectionID      = "Acp-Connection-Id"
	headerSessionID         = "Acp-Session-Id"
	maxBodyBytes            = 16 << 20
	// protocolVersion is the ACP version the stub agent claims. Per the spec
	// the agent answers with its latest version when it doesn't support the
	// client's, so always answering 1 is correct.
	protocolVersion = 1
	// disconnectGrace is how long after a connection stream closes we wait
	// for a DELETE or reconnect before calling the client disconnected.
	disconnectGrace = 2 * time.Second
)

const (
	// defaultKeepalive paces SSE comment lines so a vanished client surfaces
	// as a write error instead of a stream held open forever.
	defaultKeepalive = 15 * time.Second
	// maxBatch bounds how many elements of a JSON-RPC batch are handled.
	maxBatch = 1000
)

// Options configures a Server.
type Options struct {
	// Out receives the human-readable log. Nil disables it.
	Out io.Writer
	// JSONL, if set, receives one JSON record per logged event.
	JSONL io.Writer
	// Compact omits message bodies from the human-readable log.
	Compact bool
	// Full prints message bodies unabbreviated (by default long strings are
	// shortened; the full message stays available at /debug/messages/{seq}).
	Full bool
	// Forward, if set, also forwards observer sessions to entire-api as
	// live-session records (forward.go; a temporary stopgap).
	Forward *ForwardOptions
}

// Server is an http.Handler for the ACP endpoint. Mount it at the endpoint
// path (conventionally /acp), and DebugHandler at /debug/sessions.
type Server struct {
	reg       *registry
	log       *logger
	trk       *tracker
	grace     time.Duration
	keepalive time.Duration
	fwd       *forwarder // nil unless Options.Forward is set

	done      chan struct{} // closed by Close
	closeOnce sync.Once

	relayMu sync.Mutex
	relayN  int
	relays  map[string]relayed // pending relayed prompts, by relay id
	perms   map[string]relayed // pending offered permission requests, by relay id
}

// relayed is a session/prompt handed to a session's driver, awaiting the
// driver's answer for the participant that sent it.
type relayed struct {
	driver string          // relayed prompts: the connection asked to answer
	conn   string          // the requester's connection
	id     json.RawMessage // the requester's request id
	sess   string

	by, prompt string          // relayed prompts: who asked what (to settle its turn)
	toolCallID string          // permission requests: the tool call asked about
	request    json.RawMessage // permission requests: the offered request, for late viewers
}

// New returns a Server.
func New(opts Options) *Server {
	trk := newTracker(time.Now)
	var fwd *forwarder
	if opts.Forward != nil {
		fwd = newForwarder(*opts.Forward)
		fwd.onStatus = trk.setForward
	}
	return &Server{
		fwd:       fwd,
		reg:       newRegistry(defaultStreamBuffer),
		log:       &logger{out: opts.Out, jsonl: opts.JSONL, compact: opts.Compact, full: opts.Full, tail: newTail()},
		trk:       trk,
		grace:     disconnectGrace,
		keepalive: defaultKeepalive,
		done:      make(chan struct{}),
		relays:    map[string]relayed{},
		perms:     map[string]relayed{},
	}
}

// Close prints a summary of every session still live, then ends all open
// SSE streams so their handlers return. Call it before
// http.Server.Shutdown, which otherwise waits for streams to end on their own.
// Streams opened after Close end immediately, and pending disconnect watches
// become no-ops. It is safe to call more than once.
func (s *Server) Close() {
	s.closeOnce.Do(func() {
		close(s.done)
		if s.fwd != nil {
			s.fwd.close()
		}
		s.log.events("", s.trk.finalSummaries())
		s.reg.closeAll()
	})
}

// DebugHandler serves GET /debug/view (a live HTML page over the endpoints
// below), GET /debug/sessions (tracked session state) and
// GET /debug/messages/{seq} (a logged message in full, by its #seq) and
// GET /debug/live?session=ID (a browser-friendly SSE stream of one session) and
// GET /debug/log (the pretty log as SSE). Its
// routes are absolute: mount it at "/debug/", not under a stripped prefix.
func (s *Server) DebugHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /debug/sessions", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write(s.trk.snapshot())
	})
	mux.HandleFunc("GET /debug/messages/{seq}", func(w http.ResponseWriter, r *http.Request) {
		seq, err := strconv.Atoi(r.PathValue("seq"))
		msg, ok := s.log.message(seq)
		if err != nil || !ok {
			http.Error(w, "no stored message with that #seq", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write(msg)
	})
	mux.HandleFunc("GET /debug/live", s.handleLive)
	mux.HandleFunc("GET /debug/log", s.handleLog)
	mux.HandleFunc("GET /debug/view", s.handleView)
	return mux
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		s.handlePost(w, r)
	case http.MethodGet:
		s.handleGet(w, r)
	case http.MethodDelete:
		s.handleDelete(w, r)
	default:
		s.log.log(s.inbound(r, nil, "", "unsupported method "+r.Method))
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *Server) callOf(r *http.Request) call {
	return call{Conn: r.Header.Get(headerConnectionID), Who: identify(r, time.Now()), Proto: r.Proto}
}

// inbound builds the log entry for a request.
func (s *Server) inbound(r *http.Request, msg json.RawMessage, raw, note string) entry {
	return s.inboundAs(r, identify(r, time.Now()), msg, raw, note)
}

// inboundAs is inbound for a caller already identified, so a batch decodes
// the credential once rather than per element.
func (s *Server) inboundAs(r *http.Request, who identity, msg json.RawMessage, raw, note string) entry {
	return entry{
		Time:    time.Now(),
		Dir:     dirIn,
		HTTP:    r.Method,
		Proto:   r.Proto,
		Conn:    r.Header.Get(headerConnectionID),
		Session: r.Header.Get(headerSessionID),
		Who:     who.Label,
		Msg:     msg,
		Raw:     raw,
		Note:    note,
	}
}

func (s *Server) handlePost(w http.ResponseWriter, r *http.Request) {
	defer s.publishTasks()
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
	if err != nil {
		s.log.log(s.inbound(r, nil, "", "reading body: "+err.Error()))
		w.WriteHeader(http.StatusAccepted)
		return
	}
	var notes []string
	if len(body) > maxBodyBytes {
		body = body[:maxBodyBytes]
		notes = append(notes, "body truncated at 16 MiB")
	}
	if ct := r.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		notes = append(notes, fmt.Sprintf("spec: Content-Type must be application/json (RFD says 415), got %q", ct))
	}
	if !json.Valid(body) {
		s.log.log(s.inbound(r, nil, string(body), strings.Join(notes, "; ")))
		w.WriteHeader(http.StatusAccepted)
		return
	}

	var batch []json.RawMessage
	if bytes.HasPrefix(bytes.TrimSpace(body), []byte("[")) {
		_ = json.Unmarshal(body, &batch)
		if len(batch) == 0 {
			notes = append(notes, "spec: empty batch")
			s.log.log(s.inbound(r, nil, string(body), strings.Join(notes, "; ")))
			w.WriteHeader(http.StatusAccepted)
			return
		}
		notes = append(notes, fmt.Sprintf("spec: batch of %d (RFD says 501); handling each", len(batch)))
		if len(batch) > maxBatch {
			notes = append(notes, fmt.Sprintf("spec: batch of %d truncated to %d", len(batch), maxBatch))
			batch = batch[:maxBatch]
		}
	} else {
		batch = []json.RawMessage{body}
	}

	c := s.callOf(r)
	if len(batch) == 1 {
		var m message
		_ = json.Unmarshal(batch[0], &m)
		if m.Method == "initialize" {
			s.log.log(s.inboundAs(r, c.Who, batch[0], "", strings.Join(notes, "; ")))
			if s.fwd != nil && s.fwd.opts.ViewerBase != "" {
				// TEMPORARY (forward.go): the repo's live list in entire.io.
				w.Header().Set(HeaderForwardList, strings.TrimRight(s.fwd.opts.ViewerBase, "/"))
			}
			s.initialize(w, c, m)
			return
		}
	}

	if c.Conn == "" {
		notes = append(notes, "spec: missing "+headerConnectionID)
	} else if _, known := s.reg.get(c.Conn); !known {
		notes = append(notes, "spec: unknown "+headerConnectionID+" (RFD says 404); accepting")
	}
	if len(batch) > 1 {
		s.log.log(s.inboundAs(r, c.Who, nil, "", strings.Join(notes, "; ")))
		notes = nil
	}
	if s.fwd != nil {
		// TEMPORARY (forward.go): tell the observer its session's live link.
		// It is set once the stream opens, so a later POST carries it.
		if st := s.trk.forwardStatus(r.Header.Get(headerSessionID)); st != "" {
			w.Header().Set(HeaderForwardStatus, st)
		}
	}
	w.WriteHeader(http.StatusAccepted)

	for _, raw := range batch {
		var m message
		_ = json.Unmarshal(raw, &m)
		sessID, mismatch := sessionOf(r, m)
		msgNotes := notes
		if sessID != "" && r.Header.Get(headerSessionID) == "" && !connectionLevel[m.Method] {
			msgNotes = append(append([]string(nil), notes...), "spec: session-scoped POST without "+headerSessionID)
		}
		e := s.inboundAs(r, c.Who, raw, "", strings.Join(msgNotes, "; "))
		// A subagent's updates may travel on its parent's session stream.
		if mismatch != "" && !s.trk.isChildOf(sessID, r.Header.Get(headerSessionID)) {
			e.Events = append(e.Events, markWarn+" "+mismatch)
		}
		if s.trk.refusesControl(sessID, c.Conn, m.Method) {
			e.Events = append(e.Events, markWarn+" observer session is read-only; control refused")
			s.log.log(e)
			if m.isRequest() {
				conn, _ := s.reg.get(c.Conn)
				body, err := json.Marshal(struct {
					Version string          `json:"jsonrpc"`
					ID      json.RawMessage `json:"id"`
					Error   json.RawMessage `json:"error"`
				}{Version: jsonRPCVersion, ID: m.ID, Error: json.RawMessage(`{"code":-32003,"message":"Observer session is read-only"}`)})
				if err != nil {
					e.Events = append(e.Events, markWarn+" could not encode read-only refusal")
					s.log.log(e)
					continue
				}
				s.push(conn, sessID, m.ID, body, nil)
			}
			continue
		}
		ev, targets := s.trk.observeForward(c, m, raw, sessID)
		if s.fwd != nil {
			s.fwd.observe(c.Conn, sessID, m)
		}
		e.Events = append(e.Events, ev...)
		// Name the ACP party that said it: what the agent says is posted by
		// the client mirroring it, under that client's credential.
		if senderRole(m) == roleAgent {
			e.Who, e.Via = s.trk.agentLabel(sessID), c.Who.Label
		}
		// Which turn it belongs to; usage and turn-end lines also say who
		// prompted it and what they asked.
		if n, by, prompt, open := s.trk.turnContext(sessID, endsTurn(m)); n > 0 {
			if open || senderRole(m) == roleAgent {
				e.Turn = n
			}
			if endsOrMeasuresTurn(m) {
				var line string
				if by != "" {
					line = fmt.Sprintf("↳ turn %d: %s asked", n, by)
					if prompt != "" {
						line += fmt.Sprintf(" %q", prompt)
					}
				} else {
					line = fmt.Sprintf("↳ turn %d: started by the agent, not a client prompt", n)
				}
				if o := claudeOrigin(m); o != "" && (by == "" || !strings.HasPrefix(o, "human")) {
					line += " (origin: " + o + ")"
				}
				e.Events = append(e.Events, line)
			}
		}
		if note := permissionDecisionNote(m, c); note != "" {
			e.Events = append(e.Events, note)
		}
		if sessID != "" {
			e.Session = s.trk.label(sessID)
		}
		// Forwarding happens before the entry is logged (the forwarded count
		// goes in it), so a viewer may receive a message just before its #seq
		// line is printed. Harmless: the log is only for humans.
		if n := s.forward(targets, raw); n > 0 {
			e.Events = append(e.Events, fmt.Sprintf("%s forwarded live to %d participant(s)", markResume, n))
		}
		s.publishTasks()
		if m.Method == "session/prompt" {
			raws, targets, pev := s.trk.promptUpdates(sessID, c, m.Params)
			e.Events = append(e.Events, pev...)
			n := 0
			for _, u := range raws {
				n = max(n, s.forward(targets, u))
			}
			if len(raws) > 0 {
				e.Events = append(e.Events, fmt.Sprintf("%s prompt from %s recorded and relayed to %d participant(s) as user_message_chunk", markResume, c.Who.Label, n))
			}
		}
		if m.Method == "" && len(m.ID) > 0 {
			if ev := s.routeRelayAnswer(c, m); ev != "" {
				e.Events = append(e.Events, ev)
			}
		}
		if m.Method == "session/update" {
			if ev := s.withdrawDecided(c, sessID, m); ev != "" {
				e.Events = append(e.Events, ev)
			}
			if _, u, ok := parseUpdate(m.Params); ok && u.ToolCallID != "" {
				if id, ok := s.trk.taskOf(sessID, u.ToolCallID); ok {
					e.Sub = shortTask(id)
				}
			}
		}
		if m.Method == "session/close" && sessID != "" {
			e.Events = append(e.Events, s.dropRelays("", sessID, "session closed")...)
		}
		relayed := false
		switch {
		case m.Method == "session/prompt" && m.isRequest() && c.Conn != "":
			relayed = s.relayPrompt(c, sessID, m, &e) != ""
		case m.Method == "session/request_permission" && m.isRequest() && c.Conn != "":
			relayed = s.offerPermission(c, sessID, m, raw, &e)
		}
		s.log.log(e)
		if m.isRequest() && c.Conn != "" && !relayed {
			s.reply(c, sessID, m)
		}
	}
}

// connectionLevel are session methods the RFD routes on the connection, not
// a session stream: they may name a session without Acp-Session-Id.
var connectionLevel = map[string]bool{
	"session/new": true, "session/load": true, "session/resume": true, "session/list": true,
}

// sessionOf returns the session a message addresses: params.sessionId, else
// the Acp-Session-Id header. It reports a mismatch between the two.
func sessionOf(r *http.Request, m message) (id, mismatch string) {
	header := r.Header.Get(headerSessionID)
	var p struct {
		SessionID string `json:"sessionId"`
	}
	_ = json.Unmarshal(m.Params, &p)
	switch {
	case p.SessionID == "":
		return header, ""
	case header != "" && header != p.SessionID:
		return p.SessionID, fmt.Sprintf("%s header %q disagrees with params.sessionId %q", headerSessionID, header, p.SessionID)
	}
	return p.SessionID, ""
}

func (s *Server) initialize(w http.ResponseWriter, c call, m message) {
	conn := s.reg.create()
	c.Conn = conn.id
	var p struct {
		ClientInfo struct {
			Name    string `json:"name"`
			Version string `json:"version"`
		} `json:"clientInfo"`
		ClientCapabilities struct {
			Meta struct {
				Entire struct {
					Relay bool `json:"relay"`
				} `json:"entire"`
			} `json:"_meta"`
		} `json:"clientCapabilities"`
	}
	_ = json.Unmarshal(m.Params, &p)
	conn.relay.Store(p.ClientCapabilities.Meta.Entire.Relay)

	resp := response(m.ID, map[string]any{
		"protocolVersion": protocolVersion,
		"agentCapabilities": map[string]any{
			"loadSession": true,
			"sessionCapabilities": map[string]any{
				"resume": map[string]any{}, "close": map[string]any{}, "list": map[string]any{},
			},
		},
		"agentInfo":    map[string]any{"name": "acp-debug-server", "version": "0.1.0"},
		"authMethods":  []any{},
		"connectionId": conn.id,
	})
	w.Header().Set(headerConnectionID, conn.id)
	w.Header().Set("Content-Type", "application/json")
	w.Write(resp)

	client := strings.TrimSpace(p.ClientInfo.Name + " " + p.ClientInfo.Version)
	ev := events{markInfo + fmt.Sprintf(" connection %s opened by %s (client: %s)", conn.id, c.Who.Label, firstNonEmpty(client, "no clientInfo"))}
	if conn.relay.Load() {
		ev.add(markInfo, "%s runs prompts relayed from other participants and offers them its permission requests (relay)", conn.id)
	}
	if c.Who.Expired {
		ev.add(markWarn, "credential for %s is expired", c.Who.Label)
	}
	s.log.log(entry{Time: time.Now(), Dir: dirOut, HTTP: "200", Conn: conn.id, Who: c.Who.Label, Events: ev, Msg: resp})
}

// reply sends a stub response for a request. Responses to session/new,
// session/load, session/resume and session/list go on the connection stream
// (the client may not have a session stream yet); everything else goes on
// the session stream when there is a session.
func (s *Server) reply(c call, sessID string, m message) {
	conn, _ := s.reg.get(c.Conn)
	var result any = map[string]any{}
	var ev events
	key := sessID
	switch m.Method {
	case "session/new":
		var p struct {
			Cwd string `json:"cwd"`
		}
		_ = json.Unmarshal(m.Params, &p)
		sessID = newID("sess")
		result = map[string]any{"sessionId": sessID}
		key = connectionStream
		ev = s.trk.created(sessID, p.Cwd, c)
	case "session/load":
		key = connectionStream
		history, attached, _ := s.trk.attachViewer(sessID, c, true, false)
		ev = attached
		// One queue item for the whole replay: pushed one by one, a history
		// longer than the stream's queue would overflow it and lose the reply.
		if len(history) > 0 && !s.reg.pushAll(conn, key, history) {
			ev.add(markWarn, "replay of %d session/update messages for %s dropped: stream %q byte budget exhausted", len(history), sessID, key)
		} else {
			ev.add(markResume, "replayed %d session/update messages for %s", len(history), sessID)
		}
	case "session/resume":
		key = connectionStream
		_, ev, _ = s.trk.attachViewer(sessID, c, false, false)
	case "session/list":
		key = connectionStream
		var p struct {
			Cwd string `json:"cwd"`
		}
		_ = json.Unmarshal(m.Params, &p)
		result = map[string]any{"sessions": s.trk.list(p.Cwd)}
	case "session/prompt":
		result = map[string]any{"stopReason": "end_turn"}
		var p struct {
			Prompt []json.RawMessage `json:"prompt"`
		}
		_ = json.Unmarshal(m.Params, &p)
		ev = s.trk.stubAnswered(sessID, c.Who.Label, shorten(promptText(p.Prompt), promptPreviewLen), c)
	}
	s.push(conn, key, m.ID, response(m.ID, result), ev)
}

// claudeOrigin describes the Claude adapter's _meta._claude/origin on an
// update: who started the turn in Claude's terms (human, peer, channel).
func claudeOrigin(m message) string {
	_, u, ok := parseUpdate(m.Params)
	if !ok || len(u.Meta["_claude/origin"]) == 0 {
		return ""
	}
	var o struct {
		Kind   string `json:"kind"`
		From   string `json:"from"`
		Name   string `json:"name"`
		Server string `json:"server"`
	}
	if json.Unmarshal(u.Meta["_claude/origin"], &o) != nil || o.Kind == "" {
		return ""
	}
	s := preview(o.Kind)
	switch {
	case o.From != "":
		s += " from " + preview(firstNonEmpty(o.Name, o.From))
	case o.Server != "":
		s += " via " + preview(o.Server)
	}
	return s
}

// permissionDecisionNote names who decided a mirrored permission question
// when the client reports it as "user", "auto" or "cancel" (itself).
func permissionDecisionNote(m message, c call) string {
	_, u, ok := parseUpdate(m.Params)
	if !ok || u.Kind != "session_info_update" {
		return ""
	}
	var e struct {
		Permission *struct {
			State string `json:"state"`
			By    string `json:"by"`
		} `json:"permission"`
	}
	if json.Unmarshal(u.Meta["entire"], &e) != nil || e.Permission == nil || e.Permission.State == "pending" {
		return ""
	}
	who, how := decider(e.Permission.By, c.Who)
	switch {
	case how == "":
		return ""
	case strings.HasPrefix(how, "'s"):
		return "↳ decided by " + who + how
	default:
		return "↳ decided by " + who + ", " + how
	}
}

// endsTurn reports whether m is a turn's end: the agent's prompt result or
// a turn-end event (its details belong to the turn that just ended).
func endsTurn(m message) bool {
	return endsOrMeasuresTurn(m) && !isUsageUpdate(m)
}

func isUsageUpdate(m message) bool {
	_, u, ok := parseUpdate(m.Params)
	return ok && u.Kind == "usage_update"
}

// endsOrMeasuresTurn reports whether m reports on a turn as a whole: its
// usage, the agent's prompt result, or a turn-end event.
func endsOrMeasuresTurn(m message) bool {
	if m.Method == "" {
		var r struct {
			StopReason *string `json:"stopReason"`
		}
		return json.Unmarshal(m.Result, &r) == nil && r.StopReason != nil
	}
	_, u, ok := parseUpdate(m.Params)
	if !ok {
		return false
	}
	if u.Kind == "usage_update" {
		return true
	}
	var e struct {
		TurnEnd json.RawMessage `json:"turnEnd"`
	}
	return u.Kind == "session_info_update" && json.Unmarshal(u.Meta["entire"], &e) == nil && e.TurnEnd != nil
}

// relayPrompt hands a session/prompt from a participant to the session's
// driver (the agent-side client that advertised relay and opened its
// session stream), as a request with a server-assigned id. The driver runs
// it on the agent and answers; routeRelayAnswer passes that answer back.
// It returns the driver's connection, or "" when there is none and the stub
// should answer instead.
func (s *Server) relayPrompt(c call, sessID string, m message, e *entry) string {
	drv := s.trk.driver(sessID, c.Conn)
	if drv == "" {
		return ""
	}
	// Only while the driver reads the session stream right now: one that
	// left it (e.g. acp-chat switched sessions) would never see the prompt.
	conn, ok := s.reg.lookup(drv)
	if !ok || !conn.relay.Load() || !s.reg.reading(conn, sessID) {
		return ""
	}
	if relayCheckedHook != nil {
		relayCheckedHook()
	}
	s.relayMu.Lock()
	s.relayN++
	rid := fmt.Sprintf("relay-%d", s.relayN)
	var p struct {
		Prompt []json.RawMessage `json:"prompt"`
	}
	_ = json.Unmarshal(m.Params, &p)
	s.relays[rid] = relayed{driver: drv, conn: c.Conn, id: m.ID, sess: sessID,
		by: c.Who.Label, prompt: shorten(promptText(p.Prompt), promptPreviewLen)}
	s.relayMu.Unlock()
	req, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": rid, "method": "session/prompt", "params": withFrom(m.Params, c.Who.Label)})
	if !s.reg.push(conn, sessID, req) {
		s.relayMu.Lock()
		delete(s.relays, rid)
		s.relayMu.Unlock()
		e.Events = append(e.Events, fmt.Sprintf("%s could not relay prompt to the agent side on %s: stream buffer full; answering with the stub", markWarn, drv))
		return ""
	}
	// The driver may have stopped reading since the check above, after its
	// stream's cleanup ran: then nobody would answer, or remove, this relay.
	if !s.reg.reading(conn, sessID) {
		if !s.claim(s.relays, rid) {
			return drv // the cleanup took it and sent the prompter an error
		}
		e.Events = append(e.Events, fmt.Sprintf("%s %s stopped reading its session stream; answering with the stub", markWarn, drv))
		return ""
	}
	e.Events = append(e.Events, fmt.Sprintf("%s prompt from %s (id=%s) relayed to the agent side on %s as %s", markResume, c.Who.Label, m.ID, drv, rid))
	return drv
}

// relayCheckedHook, if set (tests only), runs between checking that the
// driver reads its stream and storing the relay: the driver may stop
// reading there, after its stream's cleanup could see the relay.
var relayCheckedHook func()

// routeRelayAnswer passes a driver's answer to a relayed prompt back to the
// participant that sent it, under its original id. It returns a log event,
// or "" if m does not answer a relayed prompt.
func (s *Server) routeRelayAnswer(c call, m message) string {
	var rid string
	if json.Unmarshal(m.ID, &rid) != nil {
		return ""
	}
	s.relayMu.Lock()
	r, ok := s.relays[rid]
	perm, isPerm := s.perms[rid]
	s.relayMu.Unlock()
	switch {
	case isPerm:
		// Only those the question was offered to may answer it: anyone
		// else (another local client, or a web page's blind POST) is
		// ignored and the question stays open.
		if !s.isParticipant(perm.sess, perm.conn, c.Conn) {
			return fmt.Sprintf("%s answer to %s from %s ignored: not a participant of %s", markWarn, rid, firstNonEmpty(c.Who.Label, "anonymous"), perm.sess)
		}
		if !s.claim(s.perms, rid) {
			return "" // answered meanwhile: the first answer wins
		}
		return s.routePermissionAnswer(c, rid, perm, m)
	case !ok:
		return ""
	case c.Conn != r.driver:
		return fmt.Sprintf("%s answer to %s from %s ignored: only the agent side on %s answers it", markWarn, rid, firstNonEmpty(c.Who.Label, "anonymous"), r.driver)
	case !s.claim(s.relays, rid):
		return ""
	}
	conn, ok := s.reg.lookup(r.conn)
	if !ok {
		return fmt.Sprintf("%s answer to %s dropped: the prompter's connection %s is gone", markWarn, rid, r.conn)
	}
	resp := map[string]any{"jsonrpc": "2.0", "id": r.id}
	note := ""
	if len(m.Error) > 0 {
		resp["error"] = m.Error
		// Refused: the prompt never ran, so its turn must not stay open.
		if ev := s.trk.promptAbandoned(r.sess, r.by, r.prompt, "error"); ev != "" {
			note = "; " + ev
		}
	} else {
		resp["result"] = m.Result
	}
	b, _ := json.Marshal(resp)
	s.push(conn, r.sess, r.id, b, nil)
	return fmt.Sprintf("%s answer to %s routed to %s as id=%s%s", markResume, rid, r.conn, r.id, note)
}

// offerPermission offers a session/request_permission from a relay client
// (acp-chat, which asks its agent's permission questions here as well as
// in its terminal) to the session's other participants, as a request with
// a server-assigned id. The first answer is routed back to the client;
// viewers that open later are offered it too, until it is answered or the
// client mirrors its own decision. It reports false for clients that did
// not advertise relay, which keep the stub answer.
func (s *Server) offerPermission(c call, sessID string, m message, raw []byte, e *entry) bool {
	conn, ok := s.reg.lookup(c.Conn)
	if sessID == "" || !ok || !conn.relay.Load() {
		return false
	}
	var p struct {
		ToolCall struct {
			ToolCallID string `json:"toolCallId"`
		} `json:"toolCall"`
	}
	_ = json.Unmarshal(m.Params, &p)
	s.relayMu.Lock()
	s.relayN++
	rid := fmt.Sprintf("perm-%d", s.relayN)
	req, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": rid, "method": "session/request_permission", "params": m.Params})
	s.perms[rid] = relayed{conn: c.Conn, id: m.ID, sess: sessID, toolCallID: p.ToolCall.ToolCallID, request: req}
	s.relayMu.Unlock()
	n := s.forward(s.trk.participants(sessID, c.Conn), req)
	e.Events = append(e.Events, fmt.Sprintf("%s permission request %s offered to %d participant(s) as %s; the first answer goes back to %s", markResume, m.ID, n, rid, c.Conn))
	return true
}

// isParticipant reports whether conn takes part in the session (a viewer or
// writer of it or an ancestor), other than the requester.
func (s *Server) isParticipant(sess, requester, conn string) bool {
	if conn == "" || conn == requester {
		return false
	}
	for _, t := range s.trk.participants(sess, requester) {
		if t.Conn == conn {
			return true
		}
	}
	return false
}

// claim removes rid from m, reporting whether it was still there.
func (s *Server) claim(m map[string]relayed, rid string) bool {
	s.relayMu.Lock()
	defer s.relayMu.Unlock()
	if _, ok := m[rid]; !ok {
		return false
	}
	delete(m, rid)
	return true
}

// dropRelays ends what is pending on conn's behalf, or for sess: relayed
// prompts its driver will never answer get an error answer, so their
// prompters stop waiting, and its permission questions are withdrawn.
func (s *Server) dropRelays(conn, sess, why string) events {
	return s.dropRelaysWhere(func(r relayed) bool {
		return (conn != "" && r.driver == conn) || (sess != "" && r.sess == sess)
	}, func(r relayed) bool {
		return (conn != "" && r.conn == conn) || (sess != "" && r.sess == sess)
	}, why)
}

// dropRelaysWhere is dropRelays for the relays and permission questions the
// predicates pick.
func (s *Server) dropRelaysWhere(relay, perm func(relayed) bool, why string) events {
	s.relayMu.Lock()
	var failed []relayed
	var ev events
	for rid, r := range s.relays {
		if relay(r) {
			delete(s.relays, rid)
			failed = append(failed, r)
			ev.add(markWarn, "relayed prompt %s for %s failed: %s", rid, r.conn, why)
		}
	}
	for rid, r := range s.perms {
		if perm(r) {
			delete(s.perms, rid)
			ev.add(markInfo, "permission request %s withdrawn: %s", rid, why)
		}
	}
	s.relayMu.Unlock()
	sort.Strings(ev)
	for _, r := range failed {
		if e := s.trk.promptAbandoned(r.sess, r.by, r.prompt, "cancelled"); e != "" {
			ev = append(ev, e)
		}
		if pc, ok := s.reg.lookup(r.conn); ok {
			b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": r.id,
				"error": map[string]any{"code": -32002, "message": "the agent side went away before answering: " + why}})
			s.push(pc, r.sess, r.id, b, nil)
		}
	}
	return ev
}

// streamReading reports whether connID reads its stream for key right now.
func (s *Server) streamReading(connID, key string) bool {
	c, ok := s.reg.lookup(connID)
	return ok && s.reg.reading(c, key)
}

// routePermissionAnswer sends the first answer to an offered permission
// request back to the client that asked, under its own id, with who
// answered in result._meta.entire.from.
func (s *Server) routePermissionAnswer(c call, rid string, r relayed, m message) string {
	conn, ok := s.reg.lookup(r.conn)
	if !ok {
		return fmt.Sprintf("%s answer to %s dropped: the requester's connection %s is gone", markWarn, rid, r.conn)
	}
	resp := map[string]any{"jsonrpc": "2.0", "id": r.id}
	if len(m.Error) > 0 {
		resp["error"] = m.Error
	} else {
		resp["result"] = withFrom(m.Result, c.Who.Label)
	}
	b, _ := json.Marshal(resp)
	// On the stream the requester reads: a subagent's question is asked on
	// the subagent's session, but its client reads the parent's stream.
	key := r.sess
	for _, id := range s.trk.ancestors(r.sess) {
		if s.reg.reading(conn, id) {
			key = id
			break
		}
	}
	s.push(conn, key, r.id, b, nil)
	return fmt.Sprintf("%s answer to %s from %s routed to %s as id=%s", markResume, rid, c.Who.Label, r.conn, r.id)
}

// withdrawDecided withdraws offered permission requests the requester has
// decided itself, which it reports by mirroring a _meta.entire.permission
// event that is no longer pending.
func (s *Server) withdrawDecided(c call, sessID string, m message) string {
	sid, u, ok := parseUpdate(m.Params)
	if !ok || u.Kind != "session_info_update" || len(u.Meta["entire"]) == 0 {
		return ""
	}
	if sid != "" {
		sessID = sid
	}
	var ev struct {
		Permission *struct {
			State      string `json:"state"`
			ToolCallID string `json:"toolCallId"`
		} `json:"permission"`
	}
	if json.Unmarshal(u.Meta["entire"], &ev) != nil || ev.Permission == nil || ev.Permission.State == "pending" {
		return ""
	}
	s.relayMu.Lock()
	defer s.relayMu.Unlock()
	var gone []string
	for rid, r := range s.perms {
		if r.conn == c.Conn && r.sess == sessID && r.toolCallID == ev.Permission.ToolCallID {
			delete(s.perms, rid)
			gone = append(gone, rid)
		}
	}
	if len(gone) == 0 {
		return ""
	}
	sort.Strings(gone)
	return fmt.Sprintf("%s permission request(s) %s withdrawn: decided by the requester", markInfo, strings.Join(gone, ", "))
}

// pendingPermissions returns the offered, unanswered permission requests
// for a session, oldest first, for a viewer that just attached.
func (s *Server) pendingPermissions(sessID string) [][]byte {
	s.relayMu.Lock()
	all := make(map[string]relayed, len(s.perms))
	for rid, r := range s.perms {
		all[rid] = r
	}
	s.relayMu.Unlock()
	// Filtered outside relayMu, so it is never held with the tracker lock.
	var rids []string
	for rid, r := range all {
		// Its subagents' questions too: live, they reach a parent's viewers.
		if s.trk.within(r.sess, sessID) {
			rids = append(rids, rid)
		}
	}
	sort.Slice(rids, func(i, j int) bool { return relayNum(rids[i]) < relayNum(rids[j]) })
	out := make([][]byte, 0, len(rids))
	for _, rid := range rids {
		out = append(out, all[rid].request)
	}
	return out
}

func relayNum(rid string) int {
	n, _ := strconv.Atoi(rid[strings.LastIndexByte(rid, '-')+1:])
	return n
}

// withFrom adds _meta.entire.from (who sent the prompt) to session/prompt
// params, keeping everything else.
func withFrom(params json.RawMessage, from string) json.RawMessage {
	var p map[string]json.RawMessage
	if json.Unmarshal(params, &p) != nil || p == nil {
		return params
	}
	var meta, ent map[string]json.RawMessage
	_ = json.Unmarshal(p["_meta"], &meta)
	if meta == nil {
		meta = map[string]json.RawMessage{}
	}
	_ = json.Unmarshal(meta["entire"], &ent)
	if ent == nil {
		ent = map[string]json.RawMessage{}
	}
	ent["from"], _ = json.Marshal(from)
	meta["entire"], _ = json.Marshal(ent)
	p["_meta"], _ = json.Marshal(meta)
	out, _ := json.Marshal(p)
	return out
}

// forward pushes a session/update to each participant's session stream and
// returns how many it reached. Writers that never opened that stream (e.g.
// an agent-side client that only POSTs) are skipped.
func (s *Server) forward(targets []target, raw []byte) int {
	n := 0
	for _, t := range targets {
		conn, ok := s.reg.lookup(t.Conn)
		if !ok || (!t.Always && !s.reg.opened(conn, t.Key)) {
			continue
		}
		if s.reg.push(conn, t.Key, raw) {
			n++
		} else {
			s.log.events(t.Conn, events{fmt.Sprintf("%s dropped live update for participant %s: stream %q buffer full", markWarn, t.Conn, t.Key)})
		}
	}
	return n
}

// push queues msg on a stream and logs it (replayed history is not logged
// again, only counted).
func (s *Server) push(conn *connection, key string, id json.RawMessage, msg []byte, ev events) {
	if !s.reg.push(conn, key, msg) {
		s.log.events(conn.id, events{fmt.Sprintf("%s dropped outbound message for stream %q: buffer full (client never opened it?)", markWarn, key)})
		return
	}
	if id == nil && ev == nil {
		return
	}
	e := entry{Time: time.Now(), Dir: dirOut, HTTP: "SSE", Conn: conn.id, Events: ev, Msg: msg}
	if key != connectionStream {
		e.Session = s.trk.label(key)
	}
	s.log.log(e)
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	defer s.publishTasks() // runs when the stream ends: its cleanup drops relays, which can end a turn
	connID := r.Header.Get(headerConnectionID)
	sessID := r.Header.Get(headerSessionID)
	var notes []string
	if !strings.Contains(r.Header.Get("Accept"), "text/event-stream") {
		notes = append(notes, "spec: Accept must include text/event-stream (RFD says 406)")
	}
	if connID == "" {
		notes = append(notes, "spec: missing "+headerConnectionID+"; cannot route a stream")
		s.log.log(s.inbound(r, nil, "", strings.Join(notes, "; ")))
		http.Error(w, "missing "+headerConnectionID, http.StatusBadRequest)
		return
	}
	// A stream for a connection this server does not know gets 404, as the
	// RFD says: a client that was connected to a server since restarted
	// learns it must initialize again (and a client whose stream merely
	// dropped keeps its connection, relays and offered permissions).
	if c, known := s.reg.lookup(connID); !known || !c.issued {
		why := "unknown " + headerConnectionID + " (restarted server, or closed connection)"
		if known {
			why = headerConnectionID + " not from this server's initialize (only seen on posts: a client from before a restart?)"
		}
		notes = append(notes, why+": 404, the client should initialize again")
		s.log.log(s.inbound(r, nil, "", strings.Join(notes, "; ")))
		http.Error(w, "unknown "+headerConnectionID, http.StatusNotFound)
		return
	}
	c, _ := s.reg.get(connID)
	if sessID != "" && !s.trk.known(sessID) {
		notes = append(notes, "spec: unknown "+headerSessionID+" (RFD says 404); accepting")
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	st := s.reg.stream(c, sessID)
	kicked, replaced := st.attach()
	defer st.release(kicked)
	if replaced {
		notes = append(notes, "replaced an existing reader for this stream")
	}
	scope := "connection"
	if sessID != "" {
		scope = "session"
	}
	e := s.inbound(r, nil, "", strings.Join(append([]string{"open " + scope + " stream"}, notes...), "; "))
	if sessID != "" {
		e.Session = s.trk.label(sessID)
	}
	s.log.log(e)

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	end := func(why string) {
		e := entry{Time: time.Now(), Dir: dirIn, HTTP: "GET", Conn: connID, Session: s.trk.label(sessID), Note: scope + " stream ended: " + why}
		// Prompts relayed to this client on this stream will not be run
		// (it left the session, e.g. switched to another).
		if sessID != "" {
			e.Events = s.dropRelaysWhere(func(r relayed) bool { return r.driver == connID && r.sess == sessID },
				func(relayed) bool { return false }, "its client stopped reading the session stream")
		}
		s.log.log(e)
	}
	// writeFailed ends the stream and starts the disconnect watch, as a
	// vanished client would otherwise go unreported. Any stream starts it,
	// not just the connection stream: whichever of a client's streams ends
	// last is the one that leaves it fully idle.
	writeFailed := func(err error) {
		end("write failed: " + err.Error())
		s.watchDisconnect(c)
	}
	ping := time.NewTicker(s.keepalive)
	defer ping.Stop()
	for {
		// A replaced or shut-down reader must not dequeue: select picks among
		// ready cases at random, so check these first.
		select {
		case <-kicked:
			end("replaced by a newer reader")
			return
		case <-c.closed:
			end("connection closed")
			return
		case <-s.done:
			end("server closed")
			return
		default:
		}
		select {
		case <-ping.C:
			if _, err := io.WriteString(w, ": ping\n\n"); err != nil {
				writeFailed(err)
				return
			}
			flusher.Flush()
		case item := <-st.queue:
			st.taken(item)
			if _, err := w.Write(item); err != nil {
				writeFailed(err)
				return
			}
			flusher.Flush()
		case <-kicked:
			end("replaced by a newer reader")
			return
		case <-c.closed:
			end("connection closed")
			return
		case <-s.done:
			end("server closed")
			return
		case <-r.Context().Done():
			end("client went away")
			s.watchDisconnect(c)
			return
		}
	}
}

// publishTasks sends recorded task changes to browser live views.
func (s *Server) publishTasks() {
	for _, ch := range s.trk.takeTaskChanges() {
		conn, ok := s.reg.lookup(ch.Target.Conn)
		if !ok || !conn.liveView.Load() || len(ch.Frame) == 0 {
			continue
		}
		if !s.reg.pushFrame(conn, ch.Target.Key, ch.Frame) {
			s.log.events(ch.Target.Conn, events{fmt.Sprintf("%s dropped live update for participant %s: stream %q buffer full", markWarn, ch.Target.Conn, ch.Target.Key)})
		}
	}
}

// watchDisconnect checks, after a grace period, whether a client whose
// stream dropped is really gone. A client that still has any
// stream attached, or that sent a request within the grace window, is left
// alone (a recent request is re-checked once its window passes); one fully idle is reported and its
// connection removed.
func (s *Server) watchDisconnect(c *connection) {
	var check func()
	check = func() {
		select {
		case <-s.done:
			return
		default:
		}
		if idle := c.idleFor(); idle < s.grace {
			time.AfterFunc(s.grace-idle, check)
			return
		}
		if s.reg.removeIfIdle(c) {
			s.log.events(c.id, append(s.trk.connStreamGone(c.id), s.dropRelays(c.id, "", "its client disconnected")...))
		}
		s.publishTasks()
	}
	time.AfterFunc(s.grace, check)
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	defer s.publishTasks()
	connID := r.Header.Get(headerConnectionID)
	note := "terminate connection"
	switch {
	case connID == "":
		note += "; spec: missing " + headerConnectionID + " (RFD says 400)"
	case !s.reg.remove(connID):
		note += " (unknown; RFD says 404)"
	}
	e := s.inbound(r, nil, "", note)
	e.Events = append(s.trk.connDeleted(connID), s.dropRelays(connID, "", "its client sent DELETE")...)
	if s.fwd != nil && connID != "" {
		s.fwd.connGone(connID)
	}
	s.log.log(e)
	w.WriteHeader(http.StatusAccepted)
}

func response(id json.RawMessage, result any) []byte {
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
	return b
}

// sseData frames msg as one SSE event. JSON is compacted to a single line,
// since a raw newline would end the event early. Anything that isn't JSON
// gets one data: field per line, as the SSE spec says, so the frame survives.
func sseData(msg []byte) []byte {
	var b bytes.Buffer
	if err := json.Compact(&b, msg); err == nil {
		return []byte("data: " + b.String() + "\n\n")
	}
	b.Reset()
	for _, line := range strings.Split(strings.ReplaceAll(string(msg), "\r\n", "\n"), "\n") {
		b.WriteString("data: " + strings.TrimSuffix(line, "\r") + "\n")
	}
	b.WriteString("\n")
	return b.Bytes()
}
