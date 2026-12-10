//nolint:goconst // the wire's keys and values, as entire-api writes them
package streamtest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Model is an httptest model of entire-api for the console: the live
// session ingest (as Ingest), the console's host routes (Appendix A of
// entire-api's console trail A plan), web control (Appendix B1 of its B1
// plan: the page's writes and the host's long-poll of them,
// consolemodel_commands.go), prompts from the page (Appendix B2 of its B2
// plan, consolemodel_prompts.go), the page's stream's snapshot and the
// repo's metadata (its group), behind bearer tokens, on a clock the test
// moves (the long-poll alone waits in real time). The console's routes are
// addressed by RepoGroupID only (anything else: 400
// repo_group_id_required); the ingest by any repo id.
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
	// doesn't hold the repo (negative: every one).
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
	requests          atomic.Int64 // refusals answered: their request_id
	// idempotency are the page prompts posted with an Idempotency-Key, by
	// caller, session and key (idempotentPrompt).
	idempotency map[string]idempotencySlot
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
	Route  string // its path under host/, as entire-api names it: register, heartbeat/send, state/report, events, permissions, permissions/{request_id}/resolve, commands/claim (the poll)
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
	registered  time.Time
	seen        time.Time
	offline     bool // recorded offline since its last post
	ended       bool
	phase       string
	turn        string
	web         bool   // the page may control the session
	webReason   string // why not; "" never reported
	// What host/state (and register's agent) stored, as the page's stream
	// shows it.
	permissionMode              string
	terminals                   int
	subagents, tasks, lastError json.RawMessage
	agent                       json.RawMessage
}

type modelPerm struct {
	tool, state string
	open        json.RawMessage // the request's fields as the page sees them
	created     time.Time
}

// ControlEvent is one event of a session's control log.
type ControlEvent struct {
	ID   int64           `json:"id"`
	Kind string          `json:"kind"`
	Body json.RawMessage `json:"body"`
	At   time.Time       `json:"-"` // its created_at
}

// offlineAfter is entire-api's: a host silent this long is offline.
const offlineAfter = 45 * time.Second

// NewModel starts the model; token is the owner's (its other principals'
// tokens: SetToken). Its clock starts at a fixed time.
func NewModel(t *testing.T, ownerToken string) (*Model, string) {
	t.Helper()
	m := &Model{Ingest: &Ingest{kinds: map[string][]string{}, bodies: map[string][]json.RawMessage{}, streams: map[string][]string{}},
		now: time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC), tokens: map[string]string{ownerToken: Owner}, sessions: map[string]*modelSession{},
		limits: DefaultModelLimits, ownerToken: ownerToken, idempotency: map[string]idempotencySlot{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v0/repos/{repo}/stream/sessions/{session}/streams/{stream}/events", m.ingest)
	for _, route := range []string{routeRegister, routeHeartbeat, routeState, routeEvents, routePermissions, routeResolve} {
		mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/"+route, m.host(route))
	}
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/commands/claim", m.poll)
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/console/{route}", m.page)
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/console/permissions/{request}/propose", m.page)
	mux.HandleFunc("GET /api/v1/repos/{repo}/stream/sessions/{session}/console/events", m.consoleEvents)
	// The repo's metadata is entire-api's v1 repoMeta, not on v0 with the
	// stream's routes: a read of /api/v0/repos/{repo} is a 404, as there.
	mux.HandleFunc("GET /api/v1/repos/{repo}", m.meta)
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

// Elsewhere makes the next n host POSTs (n < 0: every one) answer as an
// entire-api cell that doesn't hold the repo: 404 not_found (the status's
// own code) with entire-api's "repo not in this region" detail. Polls:
// ElsewhereCommands.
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
	m.session(id, principal)
}

// Hold makes host hostID on machine session id's current host, online
// now, as a host on another machine that registered would be.
func (m *Model) Hold(id, hostID, machine string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.session(id, Owner)
	m.newHost(s) // a new host id, as register's
	s.announced[hostID] = true
	s.current = newModelHost(hostID, machine, m.now)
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
// session opens it as the caller's.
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
	// requestIDPattern is a permission request's ID: one its resolve
	// route can address.
	requestIDPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,256}$`)
	failures         = []string{"claude_exited", "offline", "login_expired", "claude_version", "repo_not_onboarded", "already_running"}
	failureKeys      = []string{"session_id", "path", "machine", "version", "min_version", "user"}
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
	"prompt.sent":       {{name: "seq", required: true, integer: true}},
	"prompt.read":       {{name: "seq", required: true, integer: true}, {name: "turn_id", turnID: true}}, // no turn: a slash command done
	"prompt.cancelled": {{name: "seq", required: true, integer: true},
		{name: "why", required: true, allowed: []string{"write_failed", "refused", "web_off", "stopped", "exit", "bypass"}}},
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
	HostID            string          `json:"host_id"`
	Machine           string          `json:"machine"`
	Agent             json.RawMessage `json:"agent"`
	Phase             string          `json:"phase"`
	TurnID            *string         `json:"turn_id"`
	PermissionMode    string          `json:"permission_mode"`
	TerminalsAttached int             `json:"terminals_attached"`
	Subagents         json.RawMessage `json:"subagents"`
	BackgroundTasks   json.RawMessage `json:"background_tasks"`
	LastError         json.RawMessage `json:"last_error"`
	Events            []hostEvent     `json:"events"`
	RequestID         string          `json:"request_id"` // host/permissions'; a resolve's is its path's
	Open              *struct {
		Tool             string `json:"tool"`
		Summary          string `json:"summary"`
		SummaryTruncated bool   `json:"summary_truncated"`
		SummaryRedacted  bool   `json:"summary_redacted"`
		Subagent         *struct {
			ID          string `json:"id"`
			Description string `json:"description"`
		} `json:"subagent"`
	} `json:"open"`
	// A resolve's: Decision with Via and Reason, or Expired.
	Decision string `json:"decision"`
	Via      string `json:"via"`
	Reason   string `json:"reason"`
	Expired  string `json:"expired"`
	Control  *struct {
		On     bool   `json:"on"`
		Reason string `json:"reason"`
	} `json:"control"`
}

// The host routes, under host/, as entire-api registers them.
const (
	routeRegister    = "register"
	routeHeartbeat   = "heartbeat/send"
	routeState       = "state/report"
	routeEvents      = "events"
	routePermissions = "permissions"
	routeResolve     = "permissions/{request_id}/resolve"
)

func (m *Model) host(route string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) { m.hostCall(w, r, route) }
}

func (m *Model) hostCall(w http.ResponseWriter, r *http.Request, route string) {
	data, _ := io.ReadAll(r.Body) //nolint:errcheck // a test model
	m.mu.Lock()
	defer m.mu.Unlock()
	status, answer := m.answer(r, route, data)
	m.calls = append(m.calls, ModelCall{Route: route, Token: strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), Status: status, Body: data})
	m.writeAnswer(w, status, answer)
}

// refusal is a refusal's code ("" for the status's own) and fields beyond
// it (machine, reason, detail); host writes it as entire-api's
// application/problem+json.
func refusal(code string) map[string]any {
	e := map[string]any{}
	if code != "" {
		e["code"] = code
	}
	return e
}

// notInRegion is entire-api's answer from a cell that doesn't hold the
// repo: a 404 with the status's own code, not_found.
func notInRegion() map[string]any {
	return map[string]any{"detail": "repo not in this region (locate it via /me's jurisdiction)"}
}

func invalidEvent(i int) map[string]any {
	r := refusal("invalid_event")
	r["detail"] = fmt.Sprintf("events[%d]", i)
	return r
}

// problemCodes are entire-api's codes for a refusal without a more
// specific one, by status (its problems.go).
var problemCodes = map[int]string{
	http.StatusBadRequest:            "invalid_request",
	http.StatusUnauthorized:          "unauthenticated",
	http.StatusForbidden:             "forbidden",
	http.StatusNotFound:              "not_found",
	http.StatusConflict:              "conflict",
	http.StatusRequestEntityTooLarge: "request_too_large",
	http.StatusUnprocessableEntity:   "validation_error",
}

// asProblem is refusal r of status as entire-api's problem+json: type,
// title, status, detail (prose, unless r has one), code (the status's own
// without one) and request_id, plus r's other fields.
func asProblem(status int, r any, requestID string) map[string]any {
	p := map[string]any{}
	if fields, ok := r.(map[string]any); ok {
		maps.Copy(p, fields)
	}
	code, _ := p["code"].(string) //nolint:errcheck // a string or absent
	if code == "" {
		code = problemCodes[status]
	}
	if _, ok := p["detail"]; !ok {
		p["detail"] = strings.ReplaceAll(code, "_", " ")
	}
	p["type"] = "https://entire.com/errors/" + code
	p["title"] = http.StatusText(status)
	p["status"] = status
	p["code"] = code
	p["request_id"] = requestID
	return p
}

// answer is a host route's status and body (nil: a plain 404). As
// entire-api: the repo id's form, the caller, the session and its owner,
// then the body's own checks, all before settling or writing; then
// settling, then the post's host. Its admission is a sign of life the post
// keeps whatever follows: a later refusal (a reused key, no_permission, a
// cap) still revives an offline host.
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
	if route == routeResolve {
		// The path's ID, percent-decoded (the mux's PathValue); one
		// outside the alphabet fails the path's schema.
		if b.RequestID = r.PathValue("request_id"); !requestIDPattern.MatchString(b.RequestID) {
			return http.StatusUnprocessableEntity, refusal("")
		}
	}
	bodies, status, refused := checkBody(route, &b)
	if refused != nil {
		return status, refused
	}
	m.settle(s)
	if route == routeRegister {
		return m.register(s, b)
	}
	if status, refused := m.isCurrent(s, b.HostID); refused != nil {
		return status, refused
	}
	h := s.current
	m.alive(s, h) // host.online precedes the post's own entries
	switch route {
	case routeHeartbeat:
		return http.StatusNoContent, nil
	case routeState:
		return m.state(s, h, b, data)
	case routeEvents:
		return m.events(s, b, bodies)
	case routePermissions:
		return m.openPermission(s, b)
	case routeResolve:
		return m.resolvePermission(s, b)
	}
	return http.StatusNotFound, nil
}

// checkBody is a route's checks of its body: the schema's (422) and its
// own (400); for host/events, the bodies as stored.
func checkBody(route string, b *hostBody) ([]json.RawMessage, int, any) {
	if c := b.Control; c != nil && (route == routeRegister || route == routeState) &&
		c.Reason != "" && !slices.Contains([]string{"bypass", "waiting_for_mode", "unknown_mode", "not_supported"}, c.Reason) {
		return nil, http.StatusUnprocessableEntity, refusal("")
	}
	switch route {
	case routeState:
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
	case routeEvents:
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
	case routePermissions:
		// Only an open: a body without one (a resolve sent here) fails
		// the schema and changes nothing.
		switch {
		case b.Open == nil || b.RequestID == "":
			return nil, http.StatusUnprocessableEntity, refusal("")
		case !requestIDPattern.MatchString(b.RequestID), len(b.Open.Summary) > maxSummaryBytes:
			return nil, http.StatusBadRequest, refusal("invalid_body")
		}
	case routeResolve:
		switch {
		case !slices.Contains([]string{"", "allow", "deny"}, b.Decision) || !slices.Contains([]string{"", "terminal", "web"}, b.Via) ||
			!slices.Contains([]string{"", "turn_end", "session_end"}, b.Expired):
			return nil, http.StatusUnprocessableEntity, refusal("")
		case (b.Decision == "") == (b.Expired == "") || (b.Decision != "" && b.Via == "") ||
			(b.Expired != "" && (b.Via != "" || b.Reason != "")):
			return nil, http.StatusBadRequest, refusal("invalid_body")
		}
	}
	// the handler's own check, after the schema's (422) ones
	if c := b.Control; c != nil && (route == routeRegister || route == routeState) && c.On == (c.Reason != "") {
		return nil, http.StatusBadRequest, refusal("invalid_body")
	}
	return nil, 0, nil
}

// meta is the repo's metadata (GET /api/v1/repos/{repo}), as much of it as
// the host reads: id (as addressed: the placement, or the repo_ id) and
// repo_group_id, the group's ULID.
func (m *Model) meta(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	_, ok := m.principal(r)
	m.mu.Unlock()
	repo := r.PathValue("repo")
	switch {
	case !ok:
		m.problem(w, http.StatusUnauthorized, refusal(""))
	case repo != repoID && !strings.EqualFold(repo, RepoGroupID):
		m.problem(w, http.StatusNotFound, map[string]any{"detail": "repo not found"})
	default:
		id := repoID
		if repo != repoID {
			id = RepoGroupID
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"$schema": "https://model/schemas/RepoListItem.json", //nolint:errcheck,errchkjson // a test model
			"id": id, "repo_group_id": repoGroupULID, "full_name": "entireio/model"})
	}
}

// problem writes refusal r of status as entire-api's problem+json.
func (m *Model) problem(w http.ResponseWriter, status int, r any) {
	id := fmt.Sprintf("req-%d", m.requests.Add(1))
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(asProblem(status, r, id)) //nolint:errcheck,errchkjson // a test model
}

// consoleEvents is the page's stream (GET …/console/events, SSE): its
// first frame, the snapshot {host, permissions, events, last_event_id},
// then the stream ends (the model sends no later frames). It writes
// nothing, as entire-api's: a silent host shows as settling will store it
// (offline, no turn, active turned idle) while the log is unchanged.
func (m *Model) consoleEvents(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	s, status, refused := m.caller(r)
	if refused != nil {
		m.mu.Unlock()
		m.problem(w, status, refused)
		return
	}
	snap := m.snapshot(s)
	id := ""
	if n := len(s.log); n > 0 {
		id = fmt.Sprintf("id: %d\n", n)
	}
	m.mu.Unlock()
	data, _ := json.Marshal(snap) //nolint:errcheck,errchkjson // the model's own
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	_, _ = fmt.Fprintf(w, "event: snapshot\n%sdata: %s\n\n", id, data)
}

// isoMillis is a time as entire-api writes it.
func isoMillis(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }

func rawOr(v json.RawMessage, def string) json.RawMessage {
	if len(v) == 0 {
		return json.RawMessage(def)
	}
	return v
}

// snapshot is the page's stream's first frame for s, at the model's now.
func (m *Model) snapshot(s *modelSession) map[string]any {
	var host any
	if h := s.current; h != nil {
		phase, turn := h.phase, any(nil)
		if h.turn != "" {
			turn = h.turn
		}
		if m.needsSettle(h) { // settling's view, nothing written
			turn = nil
			if phase == "active" {
				phase = "idle"
			}
		}
		// web and web_reason as entire-api's WebOn and WebReason.
		web := h.web && phase != "ended"
		reason := h.webReason
		switch {
		case web:
			reason = ""
		case phase == "ended" || reason == "":
			reason = "not_supported"
		}
		host = map[string]any{"host_id": h.id, "machine": h.machine, "online": m.online(h), "web": web, "web_reason": reason, "phase": phase,
			"turn_id": turn, "permission_mode": h.permissionMode, "terminals_attached": h.terminals,
			"subagents": rawOr(h.subagents, "[]"), "background_tasks": rawOr(h.tasks, "[]"), "last_error": rawOr(h.lastError, "null"),
			"agent": rawOr(h.agent, "null"), "registered_at": isoMillis(h.registered), "seen_at": isoMillis(h.seen)}
	}
	ids := slices.Sorted(maps.Keys(s.perms))
	slices.SortStableFunc(ids, func(a, b string) int { return s.perms[a].created.Compare(s.perms[b].created) })
	perms := []json.RawMessage{}
	for _, id := range ids {
		if p := s.perms[id]; p.state == "pending" {
			var v map[string]any
			_ = json.Unmarshal(p.open, &v) //nolint:errcheck // the model's own
			v["state"], v["created_at"] = p.state, isoMillis(p.created)
			perms = append(perms, unescaped(v))
		}
	}
	events := []map[string]any{}
	for _, e := range s.log {
		events = append(events, map[string]any{"id": e.ID, "kind": e.Kind, "body": e.Body, "created_at": isoMillis(e.At)})
	}
	return map[string]any{"host": host, "permissions": perms, "prompts": m.promptsView(s), "events": events, "last_event_id": len(s.log)}
}

// finalPromptsShown is how many final prompts (read, cancelled) the
// snapshot lists beside the open ones (entire-api's ConsoleFinalPrompts).
const finalPromptsShown = 20

// promptsView is the snapshot's prompts: the open ones and the newest
// finalPromptsShown final ones, by seq, a silent host's waiting ones shown
// cancelled (host_offline) as settling will store them, nothing written.
func (m *Model) promptsView(s *modelSession) []map[string]any {
	settling := m.needsSettle(s.current)
	finals := 0
	var shown []*modelCommand
	for i := len(s.commands) - 1; i >= 0; i-- {
		c := s.commands[i]
		if c.kind != "prompt" {
			continue
		}
		if final := c.state == "read" || c.state == "cancelled"; final {
			if finals == finalPromptsShown {
				continue
			}
			finals++
		}
		shown = append(shown, c)
	}
	slices.Reverse(shown)
	out := []map[string]any{}
	for _, c := range shown {
		state, why, updated := c.state, c.why, c.updated
		if updated.IsZero() {
			updated = c.at
		}
		if settling && state == "waiting" {
			state, why, updated = "cancelled", "host_offline", s.current.seen
			if c.at.After(updated) {
				updated = c.at
			}
		}
		v := map[string]any{"seq": c.seq, "text": c.text, "state": state, "turn_id": nil, "created_at": isoMillis(c.at), "updated_at": isoMillis(updated)}
		if why != "" {
			v["why"] = why
		}
		if c.turn != "" {
			v["turn_id"] = c.turn
		}
		out = append(out, v)
	}
	return out
}

func newModelHost(id, machine string, now time.Time) *modelHost {
	return &modelHost{id: id, machine: machine, registered: now, seen: now, phase: "idle"}
}

// needsSettle reports whether settling would record h offline now.
func (m *Model) needsSettle(h *modelHost) bool {
	return h != nil && !h.offline && !h.ended && !m.online(h)
}

func (m *Model) online(h *modelHost) bool {
	return !h.offline && m.now.Sub(h.seen) < offlineAfter
}

// settle records a silent current host offline, once: its running turn
// ends failed (unless it already ended: the first turn.end wins), then
// host.offline; the host is idle with no turn.
func (m *Model) settle(s *modelSession) {
	h := s.current
	if !m.needsSettle(h) {
		return
	}
	h.offline = true
	// Both dated the host's last post.
	if h.turn != "" && s.turnEnds[h.turn] == 0 {
		m.appendAt(s, "turn.end", map[string]string{"turn_id": h.turn, "reason": "failed"}, h.seen)
	}
	h.turn = ""
	if h.phase == "active" {
		h.phase = "idle"
	}
	m.appendAt(s, "host.offline", map[string]string{"host_id": h.id, "machine": h.machine}, h.seen)
	m.closePrompts(s, "host_offline", "waiting") // a claimed one stays the host's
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
	return m.appendAt(s, kind, body, m.now)
}

func (m *Model) appendAt(s *modelSession, kind string, body any, at time.Time) int64 {
	data, _ := json.Marshal(body) //nolint:errcheck,errchkjson // the model's own
	return m.appendRawAt(s, kind, data, at)
}

func (m *Model) appendRaw(s *modelSession, kind string, body json.RawMessage) int64 {
	return m.appendRawAt(s, kind, body, m.now)
}

func (m *Model) appendRawAt(s *modelSession, kind string, body json.RawMessage, at time.Time) int64 {
	id := int64(len(s.log) + 1)
	s.log = append(s.log, ControlEvent{ID: id, Kind: kind, Body: body, At: at})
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
		if len(b.Agent) > 0 && string(b.Agent) != "null" {
			cur.agent = b.Agent
		}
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
		if cur != nil { // the old host's claims will never be reported here
			m.closePrompts(s, "host_replaced", openPromptStates...)
		}
		s.announced[b.HostID] = true
		s.current = newModelHost(b.HostID, b.Machine, m.now)
		if len(b.Agent) > 0 && string(b.Agent) != "null" {
			s.current.agent = b.Agent
		}
		m.append(s, "host.online", body)
	}
	m.control(s, s.current, b)
	return http.StatusOK, map[string]any{"$schema": "https://model/schemas/LiveHostRegisterOutputBody.json", "host_id": b.HostID, "web": s.current.web}
}

// control records a host's control report (nil keeps it); a report of
// watch-only cancels the page's waiting prompts (web_off): a claimed one is
// the host's to report.
func (m *Model) control(s *modelSession, h *modelHost, b hostBody) {
	if b.Control == nil {
		return
	}
	h.web, h.webReason = b.Control.On, b.Control.Reason
	if !h.web {
		m.closePrompts(s, "web_off", "waiting")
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
	wasEnded := h.ended
	h.ended, h.phase = b.Phase == "ended", b.Phase
	h.turn = ""
	if b.TurnID != nil && !h.ended {
		h.turn = *b.TurnID
	}
	// PermissionMode "" and no agent keep the stored ones; last_error null
	// clears it.
	if b.PermissionMode != "" {
		h.permissionMode = b.PermissionMode
	}
	if len(b.Agent) > 0 && string(b.Agent) != "null" {
		h.agent = b.Agent
	}
	h.terminals, h.subagents, h.tasks, h.lastError = b.TerminalsAttached, b.Subagents, b.BackgroundTasks, nil
	if string(b.LastError) != "null" {
		h.lastError = b.LastError
	}
	if h.ended {
		m.expireCommands(s)
		if !wasEnded { // an ended session takes nothing more from the page
			m.closePrompts(s, "session_ended", openPromptStates...)
		}
	}
	m.control(s, h, b)
	s.state = data
	return http.StatusNoContent, nil
}

// events appends a batch (A.2): a key names one event, compared as stored
// and as JSON (the same again answers its id; another event under it
// refuses the batch); a turn's first turn.end wins (a later one answers
// its id and stores nothing under its key); a batch whose new events don't
// fit the caps is refused whole. A new command.expired must name a
// decision or stop this host may expire (lateCommands), and expires it.
// B2: a prompt report whose seq is not one of the session's prompts
// refuses the batch; one that moves its prompt (moves) passes the caps;
// each stored anew moves its prompt as the state it finds then allows
// (applyPrompt).
func (m *Model) events(s *modelSession, b hostBody, bodies []json.RawMessage) (int, any) {
	late, bad := m.lateCommands(s, b, bodies)
	if bad >= 0 {
		return http.StatusBadRequest, invalidEvent(bad)
	}
	exempt := make([]bool, len(b.Events))
	seen := map[int64]bool{}
	for i, e := range b.Events {
		if !isPromptReport(e.Kind) {
			continue
		}
		r := decodePromptReport(bodies[i])
		if s.prompt(r.Seq) == nil {
			return http.StatusBadRequest, invalidEvent(i)
		}
		exempt[i] = s.moves(b.HostID, e.Kind, r, seen)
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
			if !exempt[i] {
				added, size = added+1, size+int64(len(bodies[i]))
			}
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
	moved := false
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
			if isPromptReport(e.Kind) && s.applyPrompt(b.HostID, e.Kind, decodePromptReport(bodies[i]), m.now) {
				moved = true
			}
		}
		ids = append(ids, id)
	}
	if moved { // what a poll lists in claimed changed
		m.wakePolls(s)
	}
	return http.StatusOK, map[string]any{"$schema": "https://model/schemas/LiveHostEventsOutputBody.json", "ids": ids}
}

// openPermission opens b's request, once: opening it again answers its
// state whatever the caps.
func (m *Model) openPermission(s *modelSession, b hostBody) (int, any) {
	p := s.perms[b.RequestID]
	if p == nil {
		o := b.Open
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
		view := maps.Clone(body)
		if view["subagent"] == nil {
			view["subagent"] = nil
		}
		p = &modelPerm{tool: o.Tool, state: "pending", open: unescaped(view), created: m.now}
		s.perms[b.RequestID] = p
		m.appendRaw(s, "permission.requested", data)
	}
	return permissionAnswer(b.RequestID, p)
}

// resolvePermission resolves b's request: the first resolve wins, a later
// one answers the stored state; never refused by the caps.
func (m *Model) resolvePermission(s *modelSession, b hostBody) (int, any) {
	p := s.perms[b.RequestID]
	switch {
	case p == nil:
		return http.StatusNotFound, refusal("no_permission")
	case p.state == "pending" && b.Expired != "":
		p.state = "expired"
		m.append(s, "permission.expired", map[string]string{"request_id": b.RequestID, "tool": p.tool, "why": b.Expired})
	case p.state == "pending":
		p.state = map[string]string{"allow": "allowed", "deny": "denied"}[b.Decision]
		m.append(s, "permission.answered", map[string]string{"request_id": b.RequestID, "tool": p.tool,
			"decision": b.Decision, "via": b.Via, "reason": b.Reason})
	}
	return permissionAnswer(b.RequestID, p)
}

func permissionAnswer(id string, p *modelPerm) (int, any) {
	return http.StatusOK, map[string]any{"$schema": "https://model/schemas/LiveHostPermissionOutputBody.json", "request_id": id, "state": p.state}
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

// pusher is the request's principal, as every console route checks it: a
// repo id that isn't a repo_ id first (400 repo_group_id_required, on its
// form alone), then 401, 403 without push or for a group that isn't this
// repo's (the push gate answers both alike).
func (m *Model) pusher(r *http.Request) (string, int, any) {
	repo := r.PathValue("repo")
	if !strings.HasPrefix(repo, "repo_") {
		e := refusal("repo_group_id_required")
		e["detail"] = "this route addresses a repo by its repo_ group id (repo_ followed by the group ULID), not a placement id"
		return "", http.StatusBadRequest, e
	}
	p, ok := m.principal(r)
	switch {
	case !ok:
		return "", http.StatusUnauthorized, refusal("")
	case p == NoPush || !strings.EqualFold(repo, RepoGroupID):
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
// route; a refusal as entire-api's application/problem+json).
func (m *Model) writeAnswer(w http.ResponseWriter, status int, answer any) {
	switch {
	case status == http.StatusNoContent:
		w.WriteHeader(status)
	case answer == nil:
		w.WriteHeader(status)
		_, _ = io.WriteString(w, "404 page not found\n") //nolint:errcheck // a test model
	case status >= http.StatusBadRequest:
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(asProblem(status, answer, fmt.Sprintf("req-%d", m.requests.Add(1)))) //nolint:errcheck,errchkjson // as above
	default:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(answer) //nolint:errcheck,errchkjson // as above
	}
}
