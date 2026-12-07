//nolint:goconst // the wire's keys and values, as entire-api writes them
package streamtest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// Model is an httptest model of entire-api for the console: the live
// session ingest (as Ingest), the console's host routes (Appendix A of
// entire-api's console trail A plan), web control (Appendix B1 of its B1
// plan: the page's writes and the host's long-poll of them,
// consolemodel_commands.go) and the live-session list's console marker,
// behind bearer tokens, on a clock the test moves (the long-poll alone
// waits in real time).
// testdata/console_wire's flows, copied from entire-api, are replayed
// against it (consolemodel_test.go), so it answers as the server does.
type Model struct {
	*Ingest

	mu       sync.Mutex
	now      time.Time
	tokens   map[string]string // token → principal: owner, teammate, no_push
	sessions map[string]*modelSession
	// NoConsole makes it a server from before the console: the host routes
	// are 404 without a code.
	noConsole bool
	// elsewhere is how many host POSTs to come answer as a cell that
	// doesn't hold the repo (negative: every host call, the poll too).
	elsewhere int
	calls     []ModelCall
	limits    ModelLimits
	// url and ownerToken are the model's own, for Page.
	url, ownerToken string
	// noCommands makes it a console server from before web control: the
	// long-poll and the page's routes are 404 without a code.
	noCommands bool
	// elsewhereCommands is how many polls to come answer as a cell that
	// doesn't hold the repo.
	elsewhereCommands int
}

// ModelLimits are entire-api's console caps per session (A.11); a test
// lowers them to reach them.
type ModelLimits struct {
	PendingPermissions int   // 409 too_many_permissions on a new open beyond
	ControlEvents      int64 // 413 control_log_full: the log's events
	ControlBytes       int64 // and its bodies' bytes, as stored
}

// DefaultModelLimits are entire-api's.
var DefaultModelLimits = ModelLimits{PendingPermissions: 256, ControlEvents: 50_000, ControlBytes: 32 << 20}

// ModelCall is a host route call the model answered.
type ModelCall struct {
	Route  string // register, heartbeat, state, events, permissions, commands (the poll)
	Token  string
	Status int
	Body   json.RawMessage
}

// The principals a token can be.
const (
	Owner    = "owner"
	Teammate = "teammate"
	NoPush   = "no_push"
)

type modelSession struct {
	owner     string // the principal that opened its stream
	lastEvent time.Time
	closed    bool
	current   *modelHost
	announced map[string]bool // every host id ever registered
	log       []ControlEvent
	logBytes  int64
	keys      map[string]int64 // "<host>:<key>" → control event id
	turnEnds  map[string]int64 // turn id → its (first) turn.end's id
	perms     map[string]*modelPerm
	state     json.RawMessage // the last host/state body
	commands  []*modelCommand // the page's, seq = index+1
	cursor    int64           // commands_cursor
	sent      int64           // commands_sent: the highest seq answered to the current host
	wake      chan struct{}   // closed and replaced on every page write and host change
	parked    int             // polls parked now
}

type modelHost struct {
	id, machine string
	seen        time.Time
	offline     bool // recorded offline since its last post
	ended       bool
	phase       string
	turn        string
	web         bool   // the page may control the session
	webReason   string // why not; "" never reported
}

type modelPerm struct {
	tool, state string
}

// ControlEvent is one event of a session's control log.
type ControlEvent struct {
	ID   int64           `json:"id"`
	Kind string          `json:"kind"`
	Body json.RawMessage `json:"body"`
}

// offlineAfter is entire-api's: a host silent this long is offline.
const offlineAfter = 45 * time.Second

// NewModel starts the model; token is the owner's (its other principals'
// tokens: SetToken). Its clock starts at a fixed time.
func NewModel(t *testing.T, ownerToken string) (*Model, string) {
	t.Helper()
	m := &Model{Ingest: &Ingest{kinds: map[string][]string{}, bodies: map[string][]json.RawMessage{}, streams: map[string][]string{}},
		now: time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC), tokens: map[string]string{ownerToken: Owner}, sessions: map[string]*modelSession{},
		limits: DefaultModelLimits, ownerToken: ownerToken}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v0/repos/{repo}/stream/sessions/{session}/streams/{stream}/events", m.ingest)
	mux.HandleFunc("POST /api/v0/repos/{repo}/stream/sessions/{session}/host/{route}", m.host)
	mux.HandleFunc("GET /api/v0/repos/{repo}/stream/sessions/{session}/host/commands", m.poll)
	mux.HandleFunc("POST /api/v0/repos/{repo}/stream/sessions/{session}/console/{route}", m.page)
	mux.HandleFunc("POST /api/v0/repos/{repo}/stream/sessions/{session}/console/permissions/{request}", m.page)
	mux.HandleFunc("GET /api/v0/repos/{repo}/stream/sessions", m.list)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	m.url = srv.URL
	return m, srv.URL
}

// SetToken makes token principal's; "" revokes it (401).
func (m *Model) SetToken(token, principal string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if principal == "" {
		delete(m.tokens, token)
		return
	}
	m.tokens[token] = principal
}

// SetLimits replaces the console's caps.
func (m *Model) SetLimits(l ModelLimits) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.limits = l
}

// NoConsole makes the model a server without the console routes.
func (m *Model) NoConsole() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.noConsole = true
}

// Elsewhere makes the next n host POSTs (n < 0: every host call, the poll
// too) answer as an entire-api cell that doesn't hold the repo: 404 with
// entire-api's "repo not in this region" error and no code. A poll never
// takes a counted answer (ElsewhereCommands counts the polls').
func (m *Model) Elsewhere(n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.elsewhere = n
}

// Advance moves the model's clock.
func (m *Model) Advance(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.now = m.now.Add(d)
}

// OpenSession opens session id as principal's, as its first ingest post
// would.
func (m *Model) OpenSession(id, principal string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.session(id, principal).lastEvent = m.now
}

// Hold makes host hostID on machine session id's current host, online
// now, as a host on another machine that registered would be.
func (m *Model) Hold(id, hostID, machine string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.session(id, Owner)
	m.newHost(s) // a new host id, as register's
	s.announced[hostID] = true
	s.current = &modelHost{id: hostID, machine: machine, seen: m.now, phase: "idle"}
	m.append(s, "host.online", map[string]string{"host_id": hostID, "machine": machine})
}

// Calls returns the host route calls answered so far.
func (m *Model) Calls() []ModelCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.calls)
}

// Log returns session id's control log.
func (m *Model) Log(id string) []ControlEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s := m.sessions[id]; s != nil {
		return slices.Clone(s.log)
	}
	return nil
}

// Host returns session id's current host id and machine, and whether it is
// online now.
func (m *Model) Host(id string) (hostID, machine string, online bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.sessions[id]
	if s == nil || s.current == nil {
		return "", "", false
	}
	return s.current.id, s.current.machine, m.online(s.current)
}

// State returns the last host/state body of session id.
func (m *Model) State(id string) json.RawMessage {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s := m.sessions[id]; s != nil {
		return s.state
	}
	return nil
}

func (m *Model) session(id, owner string) *modelSession {
	s := m.sessions[id]
	if s == nil {
		s = &modelSession{owner: owner, announced: map[string]bool{}, keys: map[string]int64{}, turnEnds: map[string]int64{},
			perms: map[string]*modelPerm{}, wake: make(chan struct{})}
		m.sessions[id] = s
	}
	return s
}

func (m *Model) principal(r *http.Request) (string, bool) {
	p, ok := m.tokens[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")]
	return p, ok
}

// ingest is the transcript ingest behind the tokens; the first post of a
// session opens it as the caller's, each is its last event, and
// session.close closes it.
func (m *Model) ingest(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	p, ok := m.principal(r)
	if ok {
		m.session(r.PathValue("session"), p)
	}
	m.mu.Unlock()
	if !ok {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	m.serve(w, r)
	id := r.PathValue("session")
	closed := slices.Contains(m.Stored(id), KindClose)
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.sessions[id]
	s.lastEvent, s.closed = m.now, closed
}

// listedFor is how long an open session with no transcript event stays
// listed (entire-api's live window).
const listedFor = time.Hour

// list is the live-session list (A.8): the open sessions the caller may
// see (everyone's with push, else its own) with a transcript event within
// the last hour or, for their owner only, whose console host is online; a
// row the caller owns that has a host carries console. It does not settle.
// Rows carry only these fields of the server's.
func (m *Model) list(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.principal(r)
	if !ok {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	type row struct {
		SessionID   string         `json:"sessionId"`
		State       string         `json:"state"`
		LastEventAt string         `json:"lastEventAt"`
		Console     map[string]any `json:"console,omitempty"`
	}
	rows := []row{}
	for id, s := range m.sessions {
		own := s.owner == p
		hostOnline := s.current != nil && m.online(s.current)
		if s.closed || (!own && p == NoPush) || (m.now.Sub(s.lastEvent) > listedFor && (!own || !hostOnline)) {
			continue
		}
		x := row{SessionID: id, State: "open", LastEventAt: s.lastEvent.UTC().Format("2006-01-02T15:04:05.000Z")}
		if own && s.current != nil {
			x.Console = map[string]any{"hostOnline": hostOnline, "phase": s.current.phase, "machine": s.current.machine,
				"pendingPermissions": pending(s)}
		}
		rows = append(rows, x)
	}
	slices.SortFunc(rows, func(a, b row) int {
		if c := strings.Compare(b.LastEventAt, a.LastEventAt); c != 0 {
			return c
		}
		return strings.Compare(a.SessionID, b.SessionID)
	})
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"sessions": rows}) //nolint:errcheck,errchkjson // a test model
}

func pending(s *modelSession) int {
	n := 0
	for _, p := range s.perms {
		if p.state == "pending" {
			n++
		}
	}
	return n
}

var (
	ulidPattern = regexp.MustCompile(`^[0-7][0-9A-HJKMNP-TV-Z]{25}$`)
	keyPattern  = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	failures    = []string{"claude_exited", "offline", "login_expired", "claude_version", "repo_not_onboarded", "already_running"}
	failureKeys = []string{"session_id", "path", "machine", "version", "min_version", "user"}
)

// The console's sizes (A.11).
const (
	maxBodyBytes      = 64 << 10 // an event's body
	maxLastErrorBytes = 4 << 10  // host/state's last_error, as sent
	maxSummaryBytes   = 16 << 10
	maxValueBytes     = 1024 // a failure value
)

// fieldRule is one string or integer field of a host event's body
// (entire-api's livesession rules): the stored body holds only these, in
// this order.
type fieldRule struct {
	name     string
	required bool
	allowed  []string
	maxBytes int
	turnID   bool
	integer  bool // a positive integer (int64), spelt as one: 1.5, "3" and 1e0 refused
}

// hostKinds are the kinds a host posts, with their fields; failure's are
// its own. session.cleared is refused (400 invalid_event): the console
// refuses /clear and never posts it.
var hostKinds = map[string][]fieldRule{
	"turn.start": {{name: "turn_id", required: true, turnID: true}, {name: "permission_mode", maxBytes: 64}},
	"turn.end": {{name: "turn_id", required: true, turnID: true},
		{name: "reason", required: true, allowed: []string{"completed", "interrupted", "failed"}}, {name: "by", allowed: []string{"terminal", "web"}}},
	"terminal.attached": {},
	"terminal.detached": {},
	"failure":           nil,
	"command.expired":   {{name: "seq", required: true, integer: true}, {name: "why", required: true, allowed: []string{"late"}}},
}

// normalizeEvent is a host event's body as entire-api stores it: only the
// fields its kind names, in order (an empty optional one left out), or why
// it is refused.
func normalizeEvent(kind string, body json.RawMessage) (json.RawMessage, error) {
	rules, ok := hostKinds[kind]
	if !ok {
		return nil, fmt.Errorf("kind %q is not a host event", kind)
	}
	var obj map[string]json.RawMessage
	if len(body) > maxBodyBytes || json.Unmarshal(body, &obj) != nil || obj == nil {
		return nil, fmt.Errorf("%s: the body is not a JSON object within %d bytes", kind, maxBodyBytes)
	}
	if kind == "failure" {
		return normalizeFailure(obj)
	}
	var out bytes.Buffer
	out.WriteByte('{')
	for _, r := range rules {
		if r.integer {
			// Into an int64, json refuses 1.5, "3" and 1e0, as entire-api's.
			var n int64
			if raw, present := obj[r.name]; !present || json.Unmarshal(raw, &n) != nil || n < 1 {
				return nil, fmt.Errorf("%s: %s must be a positive integer", kind, r.name)
			}
			if out.Len() > 1 {
				out.WriteByte(',')
			}
			fmt.Fprintf(&out, "%q:%d", r.name, n)
			continue
		}
		var v string
		if raw, present := obj[r.name]; present && json.Unmarshal(raw, &v) != nil {
			return nil, fmt.Errorf("%s: %s must be a string", kind, r.name)
		}
		switch {
		case v == "" && r.required:
			return nil, fmt.Errorf("%s: %s is required", kind, r.name)
		case v == "":
			continue
		case r.allowed != nil && !slices.Contains(r.allowed, v), r.maxBytes > 0 && len(v) > r.maxBytes,
			r.turnID && !keyPattern.MatchString(v):
			return nil, fmt.Errorf("%s: %s %q is not valid", kind, r.name, v)
		}
		if out.Len() > 1 {
			out.WriteByte(',')
		}
		fmt.Fprintf(&out, "%q:%s", r.name, unescaped(v))
	}
	out.WriteByte('}')
	return out.Bytes(), nil
}

// normalizeFailure is a failure as stored, {kind, values?}: a catalogue
// kind, string values under catalogue keys, each within 1,024 bytes.
func normalizeFailure(obj map[string]json.RawMessage) (json.RawMessage, error) {
	var f struct {
		Kind   string            `json:"kind"`
		Values map[string]string `json:"values,omitempty"`
	}
	if k, ok := obj["kind"]; ok && json.Unmarshal(k, &f.Kind) != nil {
		return nil, errors.New("failure: kind must be a string")
	}
	if v, ok := obj["values"]; ok && json.Unmarshal(v, &f.Values) != nil {
		return nil, errors.New("failure: values must be strings")
	}
	if !slices.Contains(failures, f.Kind) {
		return nil, fmt.Errorf("failure: kind %q is not in the catalogue", f.Kind)
	}
	for k, v := range f.Values {
		if !slices.Contains(failureKeys, k) || len(v) > maxValueBytes {
			return nil, fmt.Errorf("failure: value %q is not allowed", k)
		}
	}
	return unescaped(f), nil
}

// unescaped is v's JSON as entire-api stores host input: without
// encoding/json's HTML escaping.
func unescaped(v any) json.RawMessage {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v) //nolint:errcheck,errchkjson // the model's own values
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
}

// sameJSON reports whether a and b are the same JSON value.
func sameJSON(a, b json.RawMessage) bool {
	var x, y any
	return json.Unmarshal(a, &x) == nil && json.Unmarshal(b, &y) == nil && reflect.DeepEqual(x, y)
}

// hostEvent is one event of host/events.
type hostEvent struct {
	Key  string          `json:"key"`
	Kind string          `json:"kind"`
	Body json.RawMessage `json:"body"`
}

// hostBody is every host route's body.
type hostBody struct {
	HostID    string          `json:"host_id"`
	Machine   string          `json:"machine"`
	Phase     string          `json:"phase"`
	TurnID    *string         `json:"turn_id"`
	LastError json.RawMessage `json:"last_error"`
	Events    []hostEvent     `json:"events"`
	RequestID string          `json:"request_id"`
	Open      *struct {
		Tool             string `json:"tool"`
		Summary          string `json:"summary"`
		SummaryTruncated bool   `json:"summary_truncated"`
		SummaryRedacted  bool   `json:"summary_redacted"`
		Subagent         *struct {
			ID          string `json:"id"`
			Description string `json:"description"`
		} `json:"subagent"`
	} `json:"open"`
	Resolve *struct {
		Decision string `json:"decision"`
		Via      string `json:"via"`
		Reason   string `json:"reason"`
		Expired  string `json:"expired"`
	} `json:"resolve"`
	Control *struct {
		On     bool   `json:"on"`
		Reason string `json:"reason"`
	} `json:"control"`
}

func (m *Model) host(w http.ResponseWriter, r *http.Request) {
	data, _ := io.ReadAll(r.Body) //nolint:errcheck // a test model
	m.mu.Lock()
	defer m.mu.Unlock()
	route := r.PathValue("route")
	status, answer := m.answer(r, route, data)
	m.calls = append(m.calls, ModelCall{Route: route, Token: strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), Status: status, Body: data})
	writeAnswer(w, status, answer)
}

func refusal(code string) map[string]any {
	e := map[string]any{"error": strings.ReplaceAll(code, "_", " ")}
	if code != "" {
		e["code"] = code
	}
	return e
}

// notInRegion is entire-api's answer from a cell that doesn't hold the
// repo: a 404 without a code.
func notInRegion() map[string]any {
	return map[string]any{"error": "repo not in this region (locate it via /me's jurisdiction)"}
}

func invalidEvent(i int) map[string]any {
	r := refusal("invalid_event")
	r["detail"] = fmt.Sprintf("events[%d]", i)
	return r
}

// answer is a host route's status and body (nil: a plain 404). As
// entire-api: the caller, the session and its owner, then the body's own
// checks, all before settling or writing; then settling, then the post's
// host. Its admission is a sign of life the post keeps whatever follows: a
// later refusal (a reused key, no_permission, a cap) still revives an
// offline host.
func (m *Model) answer(r *http.Request, route string, data []byte) (int, any) {
	if m.noConsole {
		return http.StatusNotFound, nil
	}
	if m.elsewhere != 0 {
		m.elsewhere = max(m.elsewhere-1, -1)
		return http.StatusNotFound, notInRegion()
	}
	s, status, refused := m.caller(r)
	if refused != nil {
		return status, refused
	}
	var b hostBody
	if json.Unmarshal(data, &b) != nil || !ulidPattern.MatchString(b.HostID) {
		return http.StatusUnprocessableEntity, refusal("")
	}
	bodies, status, refused := checkBody(route, &b)
	if refused != nil {
		return status, refused
	}
	m.settle(s)
	if route == "register" {
		return m.register(s, b)
	}
	if status, refused := m.isCurrent(s, b.HostID); refused != nil {
		return status, refused
	}
	h := s.current
	m.alive(s, h) // host.online precedes the post's own entries
	switch route {
	case "heartbeat":
		return http.StatusNoContent, nil
	case "state":
		return m.state(s, h, b, data)
	case "events":
		return m.events(s, b, bodies)
	case "permissions":
		return m.permission(s, b)
	}
	return http.StatusNotFound, nil
}

// checkBody is a route's checks of its body: the schema's (422) and its
// own (400); for host/events, the bodies as stored.
func checkBody(route string, b *hostBody) ([]json.RawMessage, int, any) {
	if c := b.Control; c != nil && (route == "register" || route == "state") &&
		c.Reason != "" && !slices.Contains([]string{"bypass", "waiting_for_mode", "unknown_mode", "not_supported"}, c.Reason) {
		return nil, http.StatusUnprocessableEntity, refusal("")
	}
	switch route {
	case "state":
		if !slices.Contains([]string{"active", "idle", "ended"}, b.Phase) {
			return nil, http.StatusUnprocessableEntity, refusal("")
		}
		if len(b.LastError) > maxLastErrorBytes {
			return nil, http.StatusBadRequest, refusal("invalid_body")
		}
		if len(b.LastError) > 0 && string(b.LastError) != "null" {
			var obj map[string]json.RawMessage
			if json.Unmarshal(b.LastError, &obj) != nil || obj == nil {
				return nil, http.StatusBadRequest, refusal("invalid_body")
			}
			if _, err := normalizeFailure(obj); err != nil {
				return nil, http.StatusBadRequest, refusal("invalid_body")
			}
		}
	case "events":
		if len(b.Events) == 0 || len(b.Events) > 100 {
			return nil, http.StatusUnprocessableEntity, refusal("")
		}
		bodies := make([]json.RawMessage, len(b.Events))
		for i, e := range b.Events {
			body, err := normalizeEvent(e.Kind, e.Body)
			if err != nil || !keyPattern.MatchString(e.Key) {
				return nil, http.StatusBadRequest, invalidEvent(i)
			}
			bodies[i] = body
		}
		return bodies, 0, nil
	case "permissions":
		o, res := b.Open, b.Resolve
		if b.RequestID == "" || len(b.RequestID) > 256 || (res != nil && (!slices.Contains([]string{"", "allow", "deny"}, res.Decision) ||
			!slices.Contains([]string{"", "terminal", "web"}, res.Via) || !slices.Contains([]string{"", "turn_end", "session_end"}, res.Expired))) {
			return nil, http.StatusUnprocessableEntity, refusal("")
		}
		switch {
		case (o == nil) == (res == nil):
			return nil, http.StatusBadRequest, refusal("invalid_body")
		case o != nil && len(o.Summary) > maxSummaryBytes:
			return nil, http.StatusBadRequest, refusal("invalid_body")
		case res != nil && ((res.Decision == "") == (res.Expired == "") || (res.Decision != "" && res.Via == "") ||
			(res.Expired != "" && (res.Via != "" || res.Reason != ""))):
			return nil, http.StatusBadRequest, refusal("invalid_body")
		}
	}
	// the handler's own check, after the schema's (422) ones
	if c := b.Control; c != nil && (route == "register" || route == "state") && c.On == (c.Reason != "") {
		return nil, http.StatusBadRequest, refusal("invalid_body")
	}
	return nil, 0, nil
}

func (m *Model) online(h *modelHost) bool {
	return !h.offline && m.now.Sub(h.seen) < offlineAfter
}

// settle records a silent current host offline, once: its running turn
// ends failed (unless it already ended: the first turn.end wins), then
// host.offline; the host is idle with no turn.
func (m *Model) settle(s *modelSession) {
	h := s.current
	if h == nil || h.offline || h.ended || m.online(h) {
		return
	}
	h.offline = true
	if h.turn != "" && s.turnEnds[h.turn] == 0 {
		m.append(s, "turn.end", map[string]string{"turn_id": h.turn, "reason": "failed"})
	}
	h.turn = ""
	if h.phase == "active" {
		h.phase = "idle"
	}
	m.append(s, "host.offline", map[string]string{"host_id": h.id, "machine": h.machine})
	m.expireCommands(s)
	m.wakePolls(s) // a console change: a parked poll's next pass admits its host
}

// alive is an accepted post of the current host: a sign of life.
func (m *Model) alive(s *modelSession, h *modelHost) {
	h.seen = m.now
	if h.offline {
		h.offline = false
		m.append(s, "host.online", map[string]any{"host_id": h.id, "machine": h.machine, "resumed": true})
	}
}

// append writes one of the server's own events, past the caps as
// entire-api writes them.
func (m *Model) append(s *modelSession, kind string, body any) int64 {
	data, _ := json.Marshal(body) //nolint:errcheck,errchkjson // the model's own
	return m.appendRaw(s, kind, data)
}

func (m *Model) appendRaw(s *modelSession, kind string, body json.RawMessage) int64 {
	id := int64(len(s.log) + 1)
	s.log = append(s.log, ControlEvent{ID: id, Kind: kind, Body: body})
	s.logBytes += int64(len(body))
	if kind == "turn.end" {
		if t := turnOf(body); s.turnEnds[t] == 0 {
			s.turnEnds[t] = id
		}
	}
	return id
}

func turnOf(body json.RawMessage) string {
	var e struct {
		TurnID string `json:"turn_id"`
	}
	_ = json.Unmarshal(body, &e) //nolint:errcheck // a body the model stored
	return e.TurnID
}

// fits reports whether the session's control log takes events more events
// of size more bytes. The log counts every event (the server's too); the
// caps refuse the host's writes only.
func (m *Model) fits(s *modelSession, events, size int64) bool {
	return events == 0 || (int64(len(s.log))+events <= m.limits.ControlEvents && s.logBytes+size <= m.limits.ControlBytes)
}

func (m *Model) register(s *modelSession, b hostBody) (int, any) {
	cur := s.current
	switch {
	case cur != nil && cur.id == b.HostID:
		m.alive(s, cur)
	case s.announced[b.HostID]:
		return http.StatusConflict, refusal("host_superseded")
	case cur != nil && m.online(cur) && !cur.ended:
		e := refusal("already_running")
		e["machine"] = cur.machine
		return http.StatusConflict, e
	default:
		body := map[string]any{"host_id": b.HostID, "machine": b.Machine}
		if cur != nil {
			body["replaces"] = cur.id
			for id, p := range s.perms {
				if p.state == "pending" {
					p.state = "expired"
					m.append(s, "permission.expired", map[string]string{"request_id": id, "tool": p.tool, "why": "host_replaced"})
				}
			}
		}
		m.newHost(s)
		s.announced[b.HostID] = true
		s.current = &modelHost{id: b.HostID, machine: b.Machine, seen: m.now, phase: "idle"}
		m.append(s, "host.online", body)
	}
	m.control(s.current, b)
	return http.StatusOK, map[string]any{"$schema": "https://model/schemas/LiveHostRegisterOutputBody.json", "host_id": b.HostID, "web": s.current.web}
}

// control records a host's control report (nil keeps it).
func (m *Model) control(h *modelHost, b hostBody) {
	if b.Control != nil {
		h.web, h.webReason = b.Control.On, b.Control.Reason
	}
}

// Control returns whether session id's page may control it, and why not
// (not_supported for a host that never reported control).
func (m *Model) Control(id string) (on bool, reason string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.sessions[id]
	if s == nil || s.current == nil {
		return false, ""
	}
	h := s.current
	if !h.web && h.webReason == "" {
		return false, "not_supported"
	}
	return h.web, h.webReason
}

func (m *Model) state(s *modelSession, h *modelHost, b hostBody, data []byte) (int, any) {
	h.ended, h.phase = b.Phase == "ended", b.Phase
	h.turn = ""
	if b.TurnID != nil && !h.ended {
		h.turn = *b.TurnID
	}
	m.control(h, b)
	if h.ended {
		m.expireCommands(s)
	}
	s.state = data
	return http.StatusNoContent, nil
}

// events appends a batch (A.2): a key names one event, compared as stored
// and as JSON (the same again answers its id; another event under it
// refuses the batch); a turn's first turn.end wins (a later one answers
// its id and stores nothing under its key); a batch whose new events don't
// fit the caps is refused whole. A new command.expired must name a
// decision or stop this host may expire (lateCommands), and expires it.
func (m *Model) events(s *modelSession, b hostBody, bodies []json.RawMessage) (int, any) {
	late, bad := m.lateCommands(s, b, bodies)
	if bad >= 0 {
		return http.StatusBadRequest, invalidEvent(bad)
	}
	type held struct {
		kind string
		body json.RawMessage
	}
	batch := map[string]held{}
	var added, size int64
	for i, e := range b.Events {
		key := b.HostID + ":" + e.Key
		prev, ok := batch[key]
		if id, stored := s.keys[key]; !ok && stored {
			prev, ok = held{s.log[id-1].Kind, s.log[id-1].Body}, true
		}
		if !ok {
			batch[key] = held{e.Kind, bodies[i]}
			added, size = added+1, size+int64(len(bodies[i]))
			continue
		}
		if prev.kind != e.Kind || !sameJSON(prev.body, bodies[i]) {
			return http.StatusBadRequest, invalidEvent(i)
		}
	}
	if !m.fits(s, added, size) {
		return http.StatusRequestEntityTooLarge, refusal("control_log_full")
	}
	ids := []int64{}
	for i, e := range b.Events {
		key := b.HostID + ":" + e.Key
		id, ok := s.keys[key]
		if !ok && e.Kind == "turn.end" {
			id = s.turnEnds[turnOf(bodies[i])]
			ok = id != 0
		}
		if !ok {
			id = m.appendRaw(s, e.Kind, bodies[i])
			s.keys[key] = id
			if late[i] != nil {
				late[i].state = "expired"
			}
		}
		ids = append(ids, id)
	}
	return http.StatusOK, map[string]any{"$schema": "https://model/schemas/LiveHostEventsOutputBody.json", "ids": ids}
}

func (m *Model) permission(s *modelSession, b hostBody) (int, any) {
	p := s.perms[b.RequestID]
	switch o, res := b.Open, b.Resolve; {
	case o != nil && p == nil:
		if pending(s) >= m.limits.PendingPermissions {
			return http.StatusConflict, refusal("too_many_permissions")
		}
		body := map[string]any{"request_id": b.RequestID, "tool": o.Tool, "summary": o.Summary,
			"summary_truncated": o.SummaryTruncated, "summary_redacted": o.SummaryRedacted}
		if o.Subagent != nil {
			body["subagent"] = map[string]string{"id": o.Subagent.ID, "description": o.Subagent.Description}
		}
		data, _ := json.Marshal(body) //nolint:errcheck,errchkjson // the model's own
		if !m.fits(s, 1, int64(len(data))) {
			return http.StatusRequestEntityTooLarge, refusal("control_log_full")
		}
		p = &modelPerm{tool: o.Tool, state: "pending"}
		s.perms[b.RequestID] = p
		m.appendRaw(s, "permission.requested", data)
	case res != nil && p == nil:
		return http.StatusNotFound, refusal("no_permission")
	case res != nil && p.state == "pending" && res.Expired != "":
		p.state = "expired"
		m.append(s, "permission.expired", map[string]string{"request_id": b.RequestID, "tool": p.tool, "why": res.Expired})
	case res != nil && p.state == "pending":
		p.state = map[string]string{"allow": "allowed", "deny": "denied"}[res.Decision]
		m.append(s, "permission.answered", map[string]string{"request_id": b.RequestID, "tool": p.tool,
			"decision": res.Decision, "via": res.Via, "reason": res.Reason})
	}
	return http.StatusOK, map[string]any{"$schema": "https://model/schemas/LiveHostPermissionOutputBody.json", "request_id": b.RequestID, "state": p.state}
}

// caller is the request's principal and session, as every console route
// checks them: 401, 403 (no push), 404 no_live_session, 403 not_owner (a
// session without a recorded owner is nobody's).
func (m *Model) caller(r *http.Request) (*modelSession, int, any) {
	p, status, refused := m.pusher(r)
	if refused != nil {
		return nil, status, refused
	}
	return m.owned(r, p)
}

// pusher is the request's principal: 401, 403 without push.
func (m *Model) pusher(r *http.Request) (string, int, any) {
	p, ok := m.principal(r)
	switch {
	case !ok:
		return "", http.StatusUnauthorized, refusal("")
	case p == NoPush:
		return "", http.StatusForbidden, refusal("")
	}
	return p, 0, nil
}

// owned is the request's session, owned by p: 404 no_live_session, 403
// not_owner.
func (m *Model) owned(r *http.Request, p string) (*modelSession, int, any) {
	s := m.sessions[r.PathValue("session")]
	switch {
	case s == nil:
		return nil, http.StatusNotFound, refusal("no_live_session")
	case !consoleOwns(s.owner, p):
		return nil, http.StatusForbidden, refusal("not_owner")
	}
	return s, 0, nil
}

// consoleOwns is entire-api's owner check, fail closed: a session without
// a recorded owner is nobody's.
func consoleOwns(owner, caller string) bool { return owner != "" && owner == caller }

// isCurrent refuses a host that isn't the session's current one.
func (m *Model) isCurrent(s *modelSession, hostID string) (int, any) {
	switch {
	case s.announced[hostID] && (s.current == nil || s.current.id != hostID):
		return http.StatusConflict, refusal("host_superseded")
	case s.current == nil || s.current.id != hostID:
		return http.StatusBadRequest, refusal("host_not_registered")
	}
	return 0, nil
}

// writeAnswer writes a route's answer (nil: a plain 404, as a missing
// route).
func writeAnswer(w http.ResponseWriter, status int, answer any) {
	switch {
	case status == http.StatusNoContent:
		w.WriteHeader(status)
	case answer == nil:
		w.WriteHeader(status)
		_, _ = io.WriteString(w, "404 page not found\n") //nolint:errcheck // a test model
	default:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(answer) //nolint:errcheck,errchkjson // as above
	}
}
