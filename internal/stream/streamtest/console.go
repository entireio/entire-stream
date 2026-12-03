//nolint:goconst // the model writes entire-api's bodies key by key
package streamtest

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"testing"
)

// ConsoleOptions choose the server the console talks to.
type ConsoleOptions struct {
	Old bool // an entire-api from before the console: no console routes (404 without a code)
	// OpenOnTranscript: the console routes answer 404 no_live_session
	// until the session's first transcript event reaches the ingest, as
	// entire-api opens a session from it.
	OpenOnTranscript bool
}

// Console is the ingest plus a model of entire-api's console host routes
// (the entire-api console plan's Appendix A), with the web side's actions
// for tests. It decodes bodies with its own structs, not livestream's, so
// a shape change on one side fails the tests, and is strict where
// entire-api is. Every session exists in it, unless OpenOnTranscript.
type Console struct {
	*Ingest

	opts         ConsoleOptions
	mu           sync.Mutex
	seq          int64
	inbox        map[string][]consolePrompt // pending web prompts, by session
	acks         []int64
	host         map[string]consoleHost // the online host, by session
	turn         map[string]consoleTurn // the host's latest turnId and phase, for the snapshot
	unauthorized bool
	refuseChan   int           // a status the channel answers (RefuseChannel), 0: none
	refuseState  int           // a status host/state answers (RefuseState), 0: none
	forbidChan   bool          // every channel ends with forbidden after its snapshot (ForbidChannel)
	stateRefused int           // the host/state calls refused so
	acksHeld     chan struct{} // while set, acks wait until it closes (HoldAcks)
	opened       map[string]bool
	// host/state calls: how many came, how many are being answered (and
	// the most at once), and those held (HoldStatesAfter) and waiting.
	stateCalls, statesInFlight, maxStatesInFlight int
	holdStatesAfter, statesWaiting                int
	statesHeld                                    chan struct{}
	down                                          bool
	channels                                      map[string]chan consoleFrame
	connects                                      map[string]int
	lastEventIDs                                  map[string][]string // the Last-Event-ID of each connect
	perms                                         map[string]map[string]*consolePerm
	opens                                         map[string][]json.RawMessage
	resolves                                      map[string][]string // "<request> <state> <via>"
	states                                        map[string][]json.RawMessage
	log                                           map[string][]consoleEvent // the control log, by session
	keys                                          map[string]int64          // host keys → event id
	nextID                                        int64
}

// Values and keys the model's bodies repeat.
const (
	statePending = "pending"
	keyRequestID = "requestId"
	keyDecision  = "decision"
	keySeq       = "seq"
	keyTool      = "tool"
	viaWeb       = "web"
)

type consolePrompt struct {
	Seq  int64  `json:"seq"`
	Text string `json:"text"`
}

type consoleHost struct{ id, machine string }

type consoleTurn struct {
	TurnID *string `json:"turnId"`
	Phase  string  `json:"phase"`
}

type consolePerm struct {
	tool     string
	state    string // pending, allowed, denied, expired
	proposal *consoleAnswer
}

type consoleAnswer struct {
	Decision string `json:"decision"`
	Reason   string `json:"reason"`
}

type consoleFrame struct {
	event string
	id    int64
	data  string
}

type consoleEvent struct {
	ID   int64
	Kind string
	Body json.RawMessage
	Host bool // posted through host/events
}

// The kinds a host may post, and the failure values the catalogue allows
// (Appendix A.5).
var (
	hostKinds     = []string{"prompt.sent", "prompt.read", "turn.start", "turn.end", "terminal.attached", "terminal.detached", "failure"}
	failureKinds  = []string{"claude_exited", "offline", "login_expired", "claude_version", "repo_not_onboarded", "already_running"}
	failureValues = []string{"sessionId", "path", "machine", "version", "minVersion"}
	stateFields   = []string{"hostId", "machine", "phase", "turnId", "terminalsAttached", "backgroundTasks", "subagentsRunning",
		"lastError", "subagents", "permissionMode", "agent", "after"}
	eventKey = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	// webCommands are the logged page commands the channel sends (and
	// replays after Last-Event-ID).
	webCommands = map[string]string{"interrupt.requested": "interrupt", "end.requested": "end"}
)

// NewConsole serves the ingest and, unless o.Old, the console host routes.
func NewConsole(t *testing.T, o ConsoleOptions) (*Console, string) {
	t.Helper()
	c := &Console{
		Ingest: newIngest(), opts: o,
		inbox: map[string][]consolePrompt{}, host: map[string]consoleHost{}, turn: map[string]consoleTurn{},
		channels: map[string]chan consoleFrame{}, connects: map[string]int{}, lastEventIDs: map[string][]string{},
		perms: map[string]map[string]*consolePerm{}, opens: map[string][]json.RawMessage{}, resolves: map[string][]string{},
		states: map[string][]json.RawMessage{}, log: map[string][]consoleEvent{}, keys: map[string]int64{}, opened: map[string]bool{},
	}
	mux := http.NewServeMux()
	c.register(mux, c.refusedLogin)
	if !o.Old {
		const base = "/api/v0/repos/{repo}/stream/sessions/{session}/host/"
		mux.HandleFunc("GET "+base+"channel", c.channel)
		mux.HandleFunc("POST "+base+"ack", c.gated(c.ack))
		mux.HandleFunc("POST "+base+"permissions", c.gated(c.permissions))
		mux.HandleFunc("POST "+base+"state", c.countState(c.gated(c.state)))
		mux.HandleFunc("POST "+base+"events", c.gated(c.hostEvents))
	}
	srv := httptest.NewServer(mux)
	t.Cleanup(func() {
		c.ReleaseStates()
		c.mu.Lock()
		for id, ch := range c.channels {
			close(ch)
			delete(c.channels, id)
		}
		c.mu.Unlock()
		srv.Close()
	})
	return c, srv.URL
}

// problem writes entire-api's compact error: {"error", "code", "detail"?}.
func problem(w http.ResponseWriter, status int, code, message string, detail ...string) {
	body := map[string]any{"error": message, "code": code}
	if len(detail) > 0 {
		body["detail"] = detail[0]
	}
	writeJSON(w, status, body)
}

// unprocessable is huma's 422 for a body that breaks the route's schema
// (the same compact format); handler checks answer 400.
func unprocessable(w http.ResponseWriter) {
	writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "the body does not match the route's schema"})
}

// decodeBody decodes r's JSON body into v, or answers 422.
func decodeBody(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		unprocessable(w)
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	data := marshal(v)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, data) //nolint:errcheck // the client retries
}

func (c *Console) refusedLogin(w http.ResponseWriter) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.unauthorized {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return true
	}
	if c.down {
		problem(w, http.StatusServiceUnavailable, "no_primary", "no primary")
		return true
	}
	return false
}

func (c *Console) gated(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if c.refusedLogin(w) || c.notOpen(w, r) {
			return
		}
		h(w, r)
	}
}

// notOpen answers 404 no_live_session for a session the ingest has no
// event of yet (OpenOnTranscript).
func (c *Console) notOpen(w http.ResponseWriter, r *http.Request) bool {
	id := r.PathValue("session")
	c.mu.Lock()
	opened := c.opened[id]
	c.mu.Unlock()
	if !c.opts.OpenOnTranscript || opened || len(c.Stored(id)) > 0 {
		return false
	}
	problem(w, http.StatusNotFound, "no_live_session", "no live session")
	return true
}

// appendLocked adds a control event (c.mu held) and returns its id.
func (c *Console) appendLocked(id, kind string, body any, host bool) int64 {
	data := json.RawMessage(marshal(body))
	c.nextID++
	c.log[id] = append(c.log[id], consoleEvent{ID: c.nextID, Kind: kind, Body: data, Host: host})
	return c.nextID
}

// onlineLocked records hostID as session id's host, appending host.online
// when it comes online; false (and the other's machine) when another host
// is online.
func (c *Console) onlineLocked(id, hostID, machine, after string) (other string, ok bool) {
	h, on := c.host[id]
	if on && h.id != hostID {
		return h.machine, false
	}
	if machine == "" {
		machine = h.machine
	}
	if !on {
		body := map[string]string{"machine": machine}
		if after != "" { // restart, wake, reconnect: from host/state
			body["after"] = after
		}
		c.appendLocked(id, "host.online", body, false)
	}
	c.host[id] = consoleHost{hostID, machine}
	return "", true
}

func (c *Console) refuseHost(w http.ResponseWriter, other string) {
	problem(w, http.StatusConflict, "host_connected", "this session is already running on "+other, other)
}

func (c *Console) channel(w http.ResponseWriter, r *http.Request) {
	if c.refusedLogin(w) || c.notOpen(w, r) {
		return
	}
	id, hostID := r.PathValue("session"), r.URL.Query().Get("host_id")
	c.mu.Lock()
	refuse := c.refuseChan
	c.mu.Unlock()
	if refuse != 0 {
		problem(w, refuse, "", http.StatusText(refuse))
		return
	}
	if hostID == "" {
		unprocessable(w) // huma's: the query breaks the route's schema
		return
	}
	c.mu.Lock()
	if other, ok := c.onlineLocked(id, hostID, "", ""); !ok {
		c.mu.Unlock()
		c.refuseHost(w, other)
		return
	}
	ch := make(chan consoleFrame, 64)
	c.channels[id] = ch
	c.connects[id]++
	c.lastEventIDs[id] = append(c.lastEventIDs[id], r.Header.Get("Last-Event-ID"))
	type snapPerm struct {
		RequestID string         `json:"requestId"`
		WebAnswer *consoleAnswer `json:"webAnswer,omitempty"`
	}
	perms := []snapPerm{}
	for req, p := range c.perms[id] {
		if p.state == statePending {
			perms = append(perms, snapPerm{req, p.proposal})
		}
	}
	var last int64
	if l := c.log[id]; len(l) > 0 {
		last = l[len(l)-1].ID
	}
	turn := c.turn[id] // {"turnId":null,"phase":""} before any host/state
	snap := marshal(map[string]any{"inbox": append([]consolePrompt{}, c.inbox[id]...), "permissions": perms,
		"turn": turn, "lastEventId": last})
	// Commands logged after Last-Event-ID are replayed after the snapshot.
	var replay []consoleFrame
	if since, err := strconv.ParseInt(r.Header.Get("Last-Event-ID"), 10, 64); err == nil && since > 0 {
		for _, e := range c.log[id] {
			if cmd, ok := webCommands[e.Kind]; ok && e.ID > since {
				replay = append(replay, consoleFrame{cmd, e.ID, string(e.Body)})
			}
		}
	}
	c.mu.Unlock()
	w.Header().Set("Content-Type", "text/event-stream")
	writeFrame(w, consoleFrame{"snapshot", 0, snap}) // no id: the cursor is the body's lastEventId
	for _, f := range replay {
		writeFrame(w, f)
	}
	c.mu.Lock()
	forbid := c.forbidChan
	c.mu.Unlock()
	if forbid {
		writeFrame(w, consoleFrame{event: "forbidden", data: `{"reason":"access_revoked"}`})
		c.mu.Lock()
		if c.channels[id] == ch {
			delete(c.channels, id)
		}
		c.mu.Unlock()
		return
	}
	for {
		select {
		case <-r.Context().Done():
			return
		case f, ok := <-ch:
			if !ok {
				return // Drop
			}
			writeFrame(w, f)
		}
	}
}

func writeFrame(w http.ResponseWriter, f consoleFrame) {
	if f.id > 0 {
		_, _ = fmt.Fprintf(w, "id: %d\n", f.id)
	}
	_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", f.event, f.data)
	if fl, ok := w.(http.Flusher); ok {
		fl.Flush()
	}
}

func (c *Console) ack(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Seq int64 `json:"seq"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	if body.Seq <= 0 {
		problem(w, http.StatusBadRequest, "invalid_body", "seq is required")
		return
	}
	id := r.PathValue("session")
	c.mu.Lock()
	held := c.acksHeld
	c.mu.Unlock()
	if held != nil {
		select {
		case <-held:
		case <-r.Context().Done():
			return
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case slices.Contains(c.acks, body.Seq): // a retry
	case !slices.ContainsFunc(c.inbox[id], func(p consolePrompt) bool { return p.Seq == body.Seq }):
		problem(w, http.StatusNotFound, "no_prompt", "no such prompt")
		return
	default:
		c.acks = append(c.acks, body.Seq)
		c.inbox[id] = slices.DeleteFunc(c.inbox[id], func(p consolePrompt) bool { return p.Seq == body.Seq })
		c.appendLocked(id, "prompt.sent", map[string]any{keySeq: body.Seq, "via": viaWeb}, false)
	}
	writeJSON(w, http.StatusOK, map[string]any{keySeq: body.Seq, "state": "delivered"})
}

type permissionBody struct {
	RequestID string `json:"requestId"`
	Open      *struct {
		Tool             string          `json:"tool"`
		Summary          string          `json:"summary"`
		SummaryTruncated bool            `json:"summaryTruncated"`
		SummaryRedacted  bool            `json:"summaryRedacted"`
		Subagent         json.RawMessage `json:"subagent"`
	} `json:"open"`
	Resolve *struct {
		Decision string `json:"decision"`
		Via      string `json:"via"`
		Reason   string `json:"reason"`
		Expired  string `json:"expired"`
	} `json:"resolve"`
}

func (c *Console) permissions(w http.ResponseWriter, r *http.Request) {
	data, err := io.ReadAll(r.Body)
	var body permissionBody
	if err != nil || json.Unmarshal(data, &body) != nil {
		unprocessable(w)
		return
	}
	if body.RequestID == "" || (body.Open == nil) == (body.Resolve == nil) {
		problem(w, http.StatusBadRequest, "invalid_body", "send requestId and exactly one of open or resolve")
		return
	}
	id := r.PathValue("session")
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.perms[id] == nil {
		c.perms[id] = map[string]*consolePerm{}
	}
	p := c.perms[id][body.RequestID]
	switch {
	case body.Open != nil:
		if body.Open.Tool == "" {
			problem(w, http.StatusBadRequest, "invalid_body", "tool is required")
			return
		}
		c.opens[id] = append(c.opens[id], data)
		if p == nil {
			p = &consolePerm{tool: body.Open.Tool, state: statePending}
			c.perms[id][body.RequestID] = p
			requested := map[string]any{keyRequestID: body.RequestID, keyTool: body.Open.Tool, "summary": body.Open.Summary,
				"summaryTruncated": body.Open.SummaryTruncated, "summaryRedacted": body.Open.SummaryRedacted}
			if len(body.Open.Subagent) > 0 && string(body.Open.Subagent) != "null" {
				requested["subagent"] = body.Open.Subagent
			}
			c.appendLocked(id, "permission.requested", requested, false)
		}
	case p == nil:
		problem(w, http.StatusNotFound, "no_permission", "no such permission request")
		return
	case p.state == statePending: // the first resolve wins
		res := body.Resolve
		switch {
		case res.Decision == "" && (res.Expired == "turn_end" || res.Expired == "session_end"):
			p.state = "expired"
			c.appendLocked(id, "permission.expired", map[string]string{keyRequestID: body.RequestID, keyTool: p.tool, "why": res.Expired}, false)
		case res.Expired == "" && (res.Decision == "allow" || res.Decision == "deny") && (res.Via == "terminal" || res.Via == viaWeb):
			p.state = map[string]string{"allow": "allowed", "deny": "denied"}[res.Decision]
			c.appendLocked(id, "permission.answered", map[string]string{keyRequestID: body.RequestID, keyTool: p.tool,
				keyDecision: res.Decision, "reason": res.Reason, "via": res.Via}, false)
		default:
			problem(w, http.StatusBadRequest, "invalid_body", "resolve with a decision and via, or expired")
			return
		}
		c.resolves[id] = append(c.resolves[id], body.RequestID+" "+p.state+" "+res.Via)
	}
	answer := map[string]any{keyRequestID: body.RequestID, "state": p.state}
	if p.proposal != nil {
		answer["webProposal"] = p.proposal
	}
	writeJSON(w, http.StatusOK, answer)
}

func (c *Console) state(w http.ResponseWriter, r *http.Request) {
	data, err := io.ReadAll(r.Body)
	var body struct {
		HostID    string          `json:"hostId"`
		Machine   string          `json:"machine"`
		Phase     string          `json:"phase"`
		TurnID    *string         `json:"turnId"`
		After     string          `json:"after"`
		LastError json.RawMessage `json:"lastError"`
	}
	var fields map[string]json.RawMessage
	if err != nil || json.Unmarshal(data, &body) != nil || json.Unmarshal(data, &fields) != nil {
		unprocessable(w)
		return
	}
	for k := range fields { // entire-api refuses unknown fields (webControl and commands are gone)
		if !slices.Contains(stateFields, k) {
			unprocessable(w)
			return
		}
	}
	if body.HostID == "" || body.Machine == "" ||
		!slices.Contains([]string{"active", "idle", "ended"}, body.Phase) ||
		!slices.Contains([]string{"", "restart", "wake", "reconnect"}, body.After) ||
		(len(body.LastError) > 0 && string(body.LastError) != "null" && !validFailure(body.LastError)) {
		problem(w, http.StatusBadRequest, "invalid_body", "a field is missing or not one of its values")
		return
	}
	id := r.PathValue("session")
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.refuseState != 0 {
		c.stateRefused++
		problem(w, c.refuseState, "", http.StatusText(c.refuseState))
		return
	}
	if other, ok := c.onlineLocked(id, body.HostID, body.Machine, body.After); !ok {
		c.refuseHost(w, other)
		return
	}
	c.turn[id] = consoleTurn{TurnID: body.TurnID, Phase: body.Phase}
	c.states[id] = append(c.states[id], data)
	if body.Phase == "ended" { // the host left: another may take the session
		delete(c.host, id)
	}
	writeJSON(w, http.StatusOK, map[string]bool{"hostOnline": true})
}

type hostEvent struct {
	Key  string          `json:"key"`
	Kind string          `json:"kind"`
	Body json.RawMessage `json:"body"`
	At   string          `json:"at"`
}

func (c *Console) hostEvents(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Events []hostEvent `json:"events"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	if len(body.Events) == 0 || len(body.Events) > 100 {
		problem(w, http.StatusBadRequest, "invalid_body", "1 to 100 events")
		return
	}
	for i, e := range body.Events { // the whole batch is checked first
		if !validHostEvent(e) {
			problem(w, http.StatusBadRequest, "invalid_event", "an event the host may not post", fmt.Sprintf("events[%d]", i))
			return
		}
	}
	id := r.PathValue("session")
	c.mu.Lock()
	defer c.mu.Unlock()
	ids := []int64{}
	for _, e := range body.Events {
		k := id + " host:" + e.Key
		if stored, ok := c.keys[k]; ok { // a retried key answers its stored id
			ids = append(ids, stored)
			continue
		}
		c.keys[k] = c.appendLocked(id, e.Kind, e.Body, true)
		ids = append(ids, c.keys[k])
	}
	writeJSON(w, http.StatusOK, map[string]any{"ids": ids})
}

func validHostEvent(e hostEvent) bool {
	var obj map[string]json.RawMessage
	if !eventKey.MatchString(e.Key) || !slices.Contains(hostKinds, e.Kind) || json.Unmarshal(e.Body, &obj) != nil || obj == nil {
		return false
	}
	switch e.Kind {
	case "prompt.sent":
		return string(obj["via"]) == `"terminal"`
	case "failure":
		return validFailure(e.Body)
	}
	return true
}

// validFailure is a failure entire-api takes: a catalogue kind and its
// allowed values only.
func validFailure(data json.RawMessage) bool {
	var f struct {
		Kind   string            `json:"kind"`
		Values map[string]string `json:"values"`
	}
	if json.Unmarshal(data, &f) != nil || !slices.Contains(failureKinds, f.Kind) {
		return false
	}
	for k := range f.Values {
		if !slices.Contains(failureValues, k) {
			return false
		}
	}
	return true
}

// pushLocked sends a frame to session id's open channel, if any.
func (c *Console) pushLocked(id string, f consoleFrame) {
	if ch := c.channels[id]; ch != nil {
		ch <- f
	}
}

// marshal is v as JSON; the model's values always encode.
func marshal(v any) string {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(data)
}

// WebPrompt is a prompt typed on the page: stored, pushed to the host,
// its seq returned.
func (c *Console) WebPrompt(id, text string) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	p := consolePrompt{Seq: c.seq, Text: text}
	c.inbox[id] = append(c.inbox[id], p)
	c.pushLocked(id, consoleFrame{event: "prompt", data: marshal(p)})
	return p.Seq
}

// WebAnswer is a permission answered on the page: a proposal
// (permission.proposed) until the host resolves the request.
func (c *Console) WebAnswer(id, requestID, decision, reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.perms[id][requestID]
	if p == nil || p.state != statePending {
		return // the page would get 409 already_answered / expired
	}
	p.proposal = &consoleAnswer{decision, reason}
	c.appendLocked(id, "permission.proposed", map[string]string{keyRequestID: requestID, keyTool: p.tool, keyDecision: decision}, false)
	c.pushLocked(id, consoleFrame{event: "permission.answer", data: marshal(map[string]string{keyRequestID: requestID, keyDecision: decision, "reason": reason})})
}

// webCommand logs <kind>.requested and pushes it with its event id.
func (c *Console) webCommand(id, kind string, body map[string]string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	body["via"] = viaWeb
	eid := c.appendLocked(id, kind+".requested", body, false)
	c.pushLocked(id, consoleFrame{event: kind, id: eid, data: marshal(body)})
}

// WebInterrupt is the page's interrupt of turn turnID.
func (c *Console) WebInterrupt(id, turnID string) {
	c.webCommand(id, "interrupt", map[string]string{"turnId": turnID})
}

// WebEnd is the page's end.
func (c *Console) WebEnd(id string) { c.webCommand(id, "end", map[string]string{}) }

// Drop closes session id's channel abruptly: the host must reconnect.
func (c *Console) Drop(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ch := c.channels[id]; ch != nil {
		close(ch)
		delete(c.channels, id)
	}
}

// Reconnect ends session id's channel the server's way (a reconnect
// event).
func (c *Console) Reconnect(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pushLocked(id, consoleFrame{event: "reconnect", data: `{"reason":"max_duration"}`})
}

// SetOtherHost makes another host (hostID on machine) session id's online
// one: this host gets 409 host_connected.
func (c *Console) SetOtherHost(id, hostID, machine string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.host[id] = consoleHost{hostID, machine}
}

// countState counts host/state calls, and holds those HoldStatesAfter
// holds.
func (c *Console) countState(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		c.stateCalls++
		c.statesInFlight++
		c.maxStatesInFlight = max(c.maxStatesInFlight, c.statesInFlight)
		held := c.statesHeld
		if held != nil && c.stateCalls > c.holdStatesAfter {
			c.statesWaiting++
		} else {
			held = nil
		}
		c.mu.Unlock()
		if held != nil {
			select {
			case <-held:
			case <-r.Context().Done():
			}
			c.mu.Lock()
			c.statesWaiting--
			c.mu.Unlock()
		}
		h(w, r)
		c.mu.Lock()
		c.statesInFlight--
		c.mu.Unlock()
	}
}

// HoldStatesAfter makes every host/state call after the next n wait
// until ReleaseStates.
func (c *Console) HoldStatesAfter(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.holdStatesAfter = c.stateCalls + n
	if c.statesHeld == nil {
		c.statesHeld = make(chan struct{})
	}
}

// ReleaseStates lets the held host/state calls, and every later one, go.
func (c *Console) ReleaseStates() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.statesHeld != nil {
		close(c.statesHeld)
		c.statesHeld = nil
	}
}

// StatesWaiting is how many host/state calls are held.
func (c *Console) StatesWaiting() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.statesWaiting
}

// MaxStatesInFlight is the most host/state calls answered at once.
func (c *Console) MaxStatesInFlight() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.maxStatesInFlight
}

// Open opens session id as its first transcript event would
// (OpenOnTranscript).
func (c *Console) Open(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.opened[id] = true
}

// HoldAcks makes acks wait (v true) until it is called with false.
func (c *Console) HoldAcks(v bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case v && c.acksHeld == nil:
		c.acksHeld = make(chan struct{})
	case !v && c.acksHeld != nil:
		close(c.acksHeld)
		c.acksHeld = nil
	}
}

// RefuseState makes host/state answer status (403, 503, …) from now on;
// 0 stops it.
func (c *Console) RefuseState(status int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refuseState = status
}

// StateRefusals is how many host/state calls RefuseState refused.
func (c *Console) StateRefusals() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stateRefused
}

// Forbid ends session id's channel the server's way for a host that lost
// its access: a forbidden event, then the stream ends.
func (c *Console) Forbid(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pushLocked(id, consoleFrame{event: "forbidden", data: `{"reason":"access_revoked"}`})
	if ch := c.channels[id]; ch != nil {
		close(ch)
		delete(c.channels, id)
	}
}

// ForbidChannel makes every host channel end with a forbidden event
// right after its snapshot (v true), while host/state still answers: an
// auth mismatch between the two routes.
func (c *Console) ForbidChannel(v bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.forbidChan = v
}

// RefuseChannel makes the host channel answer status (403, 422, …) from
// now on; 0 stops it.
func (c *Console) RefuseChannel(status int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refuseChan = status
}

// HostOffline is session id's host gone silent for 45 s: the server
// marks it offline (host.offline), and another host may take the session.
func (c *Console) HostOffline(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if h, ok := c.host[id]; ok {
		c.appendLocked(id, "host.offline", map[string]string{"machine": h.machine}, false)
		delete(c.host, id)
	}
}

// SetUnauthorized makes every route answer 401 (v true) or not.
func (c *Console) SetUnauthorized(v bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.unauthorized = v
}

// SetDown makes every route answer 503 no_primary (v true) or not.
func (c *Console) SetDown(v bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.down = v
}

// Connects is how many times session id's channel was opened.
func (c *Console) Connects(id string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connects[id]
}

// Connected is whether session id's channel is open.
func (c *Console) Connected(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.channels[id] != nil
}

// Acks are the acknowledged prompts' seqs, in order.
func (c *Console) Acks() []int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.acks)
}

// LastEventIDs are the Last-Event-ID headers of session id's connects.
func (c *Console) LastEventIDs(id string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.lastEventIDs[id])
}

// Resolutions are the first resolves, "<request> <state> <via>".
func (c *Console) Resolutions(id string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.resolves[id])
}

// Opened are session id's permission opens, as sent.
func (c *Console) Opened(id string) []json.RawMessage {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.opens[id])
}

// Events are the kinds of session id's whole control log, in order.
func (c *Console) Events(id string) []string { return c.kinds(id, false) }

// HostEvents are the kinds the host posted (host/events), in order.
func (c *Console) HostEvents(id string) []string { return c.kinds(id, true) }

func (c *Console) kinds(id string, hostOnly bool) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, e := range c.log[id] {
		if !hostOnly || e.Host {
			out = append(out, e.Kind)
		}
	}
	return out
}

// EventBody is the body of session id's first control event of kind.
func (c *Console) EventBody(id, kind string) json.RawMessage {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, e := range c.log[id] {
		if e.Kind == kind {
			return e.Body
		}
	}
	return nil
}

// EventBodies are the bodies of session id's control events of kind, in
// order.
func (c *Console) EventBodies(id, kind string) []json.RawMessage {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []json.RawMessage
	for _, e := range c.log[id] {
		if e.Kind == kind {
			out = append(out, e.Body)
		}
	}
	return out
}

// States are session id's host/state bodies, in the order they came.
func (c *Console) States(id string) []json.RawMessage {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.states[id])
}

// LastState is session id's latest host/state body.
func (c *Console) LastState(id string) json.RawMessage {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s := c.states[id]; len(s) > 0 {
		return s[len(s)-1]
	}
	return nil
}
