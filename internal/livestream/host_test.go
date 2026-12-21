//nolint:goconst // the routes' and bodies' literal values, as sent
package livestream_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// hostModel answers the console's host routes from a script: each request
// gets the next answer for its route (the last one repeats), and every
// request is recorded. It serves only the routes entire-api serves: the
// repo's metadata read (route "meta", GET /api/v1/repos/{repo_id}, its v1
// repoMeta), recorded apart and by default naming testGroup, and the host
// routes (POST /api/v1/repos/{repo_group_id}/stream/sessions/{session_id}/
// host/{route}, route being the rest of the path as sent, escapes kept:
// register, heartbeat/send, state/report, events, permissions,
// permissions/{request_id}/resolve and commands/claim); any other method or
// path is a 404, as entire-api's.
type hostModel struct {
	mu       sync.Mutex
	answers  map[string][]hostAnswer // by route
	requests []hostRequest
	metas    []hostRequest
}

type hostAnswer struct {
	status int
	body   string
	header map[string]string
}

type hostRequest struct {
	route, token, body string
	method, query      string
	path               string
}

// testGroup is the repo group the model's metadata names: the console's
// routes go to repo_<testGroup>.
const testGroup = "01JG0000000000000000000GRP"

func (m *hostModel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	data, _ := io.ReadAll(r.Body) //nolint:errcheck // a test model
	var route string
	switch path := r.URL.EscapedPath(); {
	case r.Method == http.MethodGet && metaRoute.MatchString(path):
		route = "meta"
	case r.Method == http.MethodPost && hostRoute.MatchString(path):
		route = hostRoute.FindStringSubmatch(path)[1]
	default:
		http.NotFound(w, r)
		return
	}
	m.mu.Lock()
	req := hostRequest{route: route, token: strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "),
		body: string(data), method: r.Method, query: r.URL.RawQuery, path: r.URL.EscapedPath()}
	a := hostAnswer{status: http.StatusNotFound}
	if route == "meta" {
		m.metas = append(m.metas, req)
		a = hostAnswer{status: http.StatusOK, body: `{"id":"` + testRepo + `","repo_group_id":"` + testGroup + `","full_name":"o/r"}`}
	} else {
		m.requests = append(m.requests, req)
	}
	answers := m.answers[route]
	if len(answers) > 0 {
		a = answers[0]
		if len(answers) > 1 {
			m.answers[route] = answers[1:]
		}
	}
	m.mu.Unlock()
	for k, v := range a.header {
		w.Header().Set(k, v)
	}
	w.WriteHeader(a.status)
	writeString(w, a.body)
}

// The routes the model serves, as entire-api registers them: the repo's
// metadata on v1 (repos.go's repoMeta, GET /repos/{repo_id} on the v1 API),
// the console's host routes on v0 (live_session_console.go).
var (
	metaRoute = regexp.MustCompile(`^/api/v1/repos/[^/]+$`)
	hostRoute = regexp.MustCompile(`^/api/v1/repos/[^/]+/stream/sessions/[^/]+/host/(register|heartbeat/send|state/report|events|permissions|permissions/[^/]+/resolve|commands/claim)$`)
)

func (m *hostModel) sent() []hostRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]hostRequest(nil), m.requests...)
}

func (m *hostModel) metaReads() []hostRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]hostRequest(nil), m.metas...)
}

func newHostModel(t *testing.T, answers map[string][]hostAnswer) (*hostModel, *fakeCreds, *livestream.Client) {
	t.Helper()
	m := &hostModel{answers: answers}
	srv := httptest.NewServer(m)
	t.Cleanup(srv.Close)
	creds := &fakeCreds{token: goodToken, apiURL: srv.URL, repoID: testRepo}
	c := livestream.NewClient(livestream.Config{Credentials: creds})
	t.Cleanup(c.Close)
	return m, creds, c
}

const (
	hostA          = "01JF0000000000000000000000"
	routeRegister  = "register"
	otherMachine   = "mini"
	routeHeartbeat = "heartbeat/send"
)

func TestRegisterHost(t *testing.T) {
	t.Parallel()
	m, _, c := newHostModel(t, map[string][]hostAnswer{routeRegister: {{status: 200,
		body: `{"$schema":"https://x/schemas/LiveHostRegisterOutputBody.json","host_id":"` + hostA + `","web":false}`}}})
	got, err := c.RegisterHost(t.Context(), "s 1", livestream.HostRegister{HostID: hostA, Machine: "mbp",
		Agent: &livestream.HostAgent{Name: "claude-code", Version: "2.1.3"}})
	if err != nil || got.HostID != hostA || got.Web {
		t.Fatalf("RegisterHost = %+v, %v", got, err)
	}
	req := m.sent()[0]
	if want := `{"host_id":"` + hostA + `","machine":"mbp","agent":{"name":"claude-code","version":"2.1.3"}}`; req.body != want {
		t.Fatalf("body %s\nwant %s", req.body, want)
	}
}

// problem is entire-api's application/problem+json refusal of a console
// route: type, title, status, detail, code and request_id, plus extra
// fields (already_running's machine, web_off's reason).
func problem(status int, code, detail string, extra ...string) hostAnswer {
	body := map[string]any{"type": "https://entire.com/errors/" + code, "title": http.StatusText(status),
		"status": status, "detail": detail, "code": code, "request_id": "req-1"}
	for i := 0; i+1 < len(extra); i += 2 {
		body[extra[i]] = extra[i+1]
	}
	data, err := json.Marshal(body)
	if err != nil {
		panic(err)
	}
	return hostAnswer{status: status, body: string(data), header: map[string]string{"Content-Type": "application/problem+json"}}
}

func TestRegisterHostRefusals(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		answer      hostAnswer
		unsupported bool
		code        string
		machine     string
		message     string
	}{
		{"another host online", problem(409, "already_running", "this session is already running on another host", "machine", otherMachine),
			false, livestream.CodeAlreadyRunning, otherMachine, "this session is already running on another host"},
		{"no session yet", problem(404, "no_live_session", "no live session with that id"), false, livestream.CodeNoLiveSession, "", "no live session with that id"},
		{"someone else's session", problem(403, "not_owner", "only the session's owner may use its console"), false, livestream.CodeNotOwner, "", "only the session's owner may use its console"},
		{"no push on the repo", problem(403, "forbidden", "push required"), false, "forbidden", "", "push required"},
		{"a body outside the schema", problem(422, "validation_error", "validation failed"), false, "validation_error", "", "validation failed"},
		{"a server without the console", hostAnswer{status: 404, body: `404 page not found`}, true, "", "", ""},
		{"a route without POST", hostAnswer{status: 405}, true, "", "", ""},
		// A 404 with no console code: the status's own (not_found), or a
		// gateway's problem without a code.
		{"a generic not_found", problem(404, "not_found", "Not Found"), true, "", "", ""},
		{"a gateway's 404", hostAnswer{status: 404, body: `{"title":"Not Found","status":404,"detail":"no route"}`}, true, "", "", ""},
		// An entire-api from before problem+json: the compact {error, code}.
		{"a compact refusal", hostAnswer{status: 409, body: `{"error":"running","code":"already_running","machine":"mini"}`}, false, livestream.CodeAlreadyRunning, otherMachine, "running"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, _, c := newHostModel(t, map[string][]hostAnswer{routeRegister: {tc.answer}})
			_, err := c.RegisterHost(t.Context(), "s1", livestream.HostRegister{HostID: hostA, Machine: "mbp"})
			if got := errors.Is(err, livestream.ErrConsoleUnsupported); got != tc.unsupported {
				t.Fatalf("unsupported = %v (%v)", got, err)
			}
			if tc.unsupported {
				return
			}
			he, ok := errors.AsType[*livestream.HostError](err)
			if !ok || he.Code != tc.code || he.Machine != tc.machine || he.Message != tc.message {
				t.Fatalf("err = %#v, want code %q machine %q message %q", he, tc.code, tc.machine, tc.message)
			}
		})
	}
}

// A refusal's reason (409 web_off's) is read beside its code.
func TestHostRefusalReason(t *testing.T) {
	t.Parallel()
	_, _, c := newHostModel(t, map[string][]hostAnswer{routeHeartbeat: {problem(409, "web_off", "web control is off", "reason", "owner_turned_off")}})
	err := c.Heartbeat(t.Context(), "s1", hostA)
	he, ok := errors.AsType[*livestream.HostError](err)
	if !ok || he.Code != "web_off" || he.Reason != "owner_turned_off" || he.Message != "web control is off" {
		t.Fatalf("err = %#v", he)
	}
	if !strings.Contains(err.Error(), "(web_off)") || !strings.Contains(err.Error(), "web control is off") {
		t.Fatalf("Error() = %q", err)
	}
}

// entire-api's 404 for a repo its cell doesn't hold (no console code, only
// its message says it) is no missing route: the host refreshes the target
// once and registers there; if the refreshed target's cell doesn't hold it
// either, the answer is ErrRepoElsewhere, not ErrConsoleUnsupported.
func TestRegisterHostNotInRegion(t *testing.T) {
	t.Parallel()
	elsewhere := problem(404, "not_found", "repo not in this region (locate it via /me's jurisdiction)").body
	ok := `{"host_id":"` + hostA + `","web":false}`
	reg := livestream.HostRegister{HostID: hostA, Machine: "mini"}
	register := func(a hostAnswer) map[string][]hostAnswer { return map[string][]hostAnswer{routeRegister: {a}} }
	t.Run("the refreshed target holds it", func(t *testing.T) {
		t.Parallel()
		m, creds, c := newHostModel(t, register(hostAnswer{status: 404, body: elsewhere}))
		right := &hostModel{answers: register(hostAnswer{status: 200, body: ok})}
		srv := httptest.NewServer(right)
		t.Cleanup(srv.Close)
		creds.freshAPIURL = srv.URL
		got, err := c.RegisterHost(t.Context(), "s1", reg)
		if err != nil || got.HostID != hostA {
			t.Fatalf("RegisterHost = %+v, %v", got, err)
		}
		if len(m.sent()) != 1 || len(right.sent()) != 1 || creds.targetRefresh != 1 {
			t.Fatalf("sent %d here, %d to the refreshed target; target refreshes %d", len(m.sent()), len(right.sent()), creds.targetRefresh)
		}
	})
	t.Run("a coded 404 isn't it", func(t *testing.T) {
		t.Parallel()
		m, creds, c := newHostModel(t, register(hostAnswer{status: 404, body: `{"error":"repo not in this region","code":"some_new_code"}`}))
		_, err := c.RegisterHost(t.Context(), "s1", reg)
		he, ok := errors.AsType[*livestream.HostError](err)
		if errors.Is(err, livestream.ErrRepoElsewhere) || errors.Is(err, livestream.ErrConsoleUnsupported) || !ok || he.Code != "some_new_code" {
			t.Fatalf("err = %v, want the server's refusal as such", err)
		}
		if len(m.sent()) != 1 || creds.targetRefresh != 0 {
			t.Fatalf("sent %d, target refreshes %d", len(m.sent()), creds.targetRefresh)
		}
	})
	for _, body := range []string{elsewhere, `{"error":"repo not in this region (locate it via /me's jurisdiction)"}`, `{"error":"Repo Not In This Region"}`} {
		t.Run("still elsewhere: "+body, func(t *testing.T) {
			t.Parallel()
			m, creds, c := newHostModel(t, register(hostAnswer{status: 404, body: body}))
			_, err := c.RegisterHost(t.Context(), "s1", reg)
			if !errors.Is(err, livestream.ErrRepoElsewhere) || errors.Is(err, livestream.ErrConsoleUnsupported) {
				t.Fatalf("err = %v, want ErrRepoElsewhere only", err)
			}
			if livestream.Retryable(err) {
				t.Fatalf("%v is retryable", err)
			}
			if len(m.sent()) != 2 || creds.targetRefresh != 1 {
				t.Fatalf("sent %d, target refreshes %d", len(m.sent()), creds.targetRefresh)
			}
		})
	}
}

// A 401 refreshes the token once and tries again; a 409 wrong_cell the
// target.
func TestHostCallsRefreshOnce(t *testing.T) {
	t.Parallel()
	m, creds, c := newHostModel(t, map[string][]hostAnswer{routeHeartbeat: {{status: 401}, problem(409, "wrong_cell", "x"), {status: 204}}})
	creds.afterRefresh = "fresh"
	if err := c.Heartbeat(t.Context(), "s1", hostA); err != nil {
		t.Fatal(err)
	}
	sent := m.sent()
	if len(sent) != 3 || sent[2].token != "fresh" || creds.tokenRefreshes != 1 || creds.targetRefresh != 1 {
		t.Fatalf("sent %+v, token refreshes %d, target refreshes %d", sent, creds.tokenRefreshes, creds.targetRefresh)
	}
}

// host/state/report always carries the turn (null when none), the
// terminals, the lists ([] when empty) and the last error (null clears it).
func TestPostHostStateBody(t *testing.T) {
	t.Parallel()
	m, _, c := newHostModel(t, map[string][]hostAnswer{"state/report": {{status: 204}}})
	if err := c.PostHostState(t.Context(), "s1", livestream.HostState{HostID: hostA, Phase: "idle"}); err != nil {
		t.Fatal(err)
	}
	want := `{"host_id":"` + hostA + `","phase":"idle","turn_id":null,"terminals_attached":0,"subagents":[],"background_tasks":[],"last_error":null}`
	if got := m.sent()[0].body; got != want {
		t.Fatalf("body %s\nwant %s", got, want)
	}
}

func TestPostHostEvents(t *testing.T) {
	t.Parallel()
	m, _, c := newHostModel(t, map[string][]hostAnswer{"events": {{status: 200, body: `{"ids":[2,3]}`}}})
	at := time.Date(2026, 12, 4, 10, 0, 0, 123456789, time.UTC)
	ids, err := c.PostHostEvents(t.Context(), "s1", hostA, []livestream.HostEvent{
		{Key: "e1", Kind: "turn.start", Body: json.RawMessage(`{"turn_id":"t1"}`), At: at},
		{Key: "e2", Kind: "turn.end", Body: json.RawMessage(`{"turn_id":"t1","reason":"completed"}`), At: at},
	})
	if err != nil || fmt.Sprint(ids) != "[2 3]" {
		t.Fatalf("ids %v, %v", ids, err)
	}
	want := `{"host_id":"` + hostA + `","events":[{"key":"e1","kind":"turn.start","body":{"turn_id":"t1"},"at":"2026-12-04T10:00:00.123Z"},` +
		`{"key":"e2","kind":"turn.end","body":{"turn_id":"t1","reason":"completed"},"at":"2026-12-04T10:00:00.123Z"}]}`
	if got := m.sent()[0].body; got != want {
		t.Fatalf("body %s\nwant %s", got, want)
	}
	if _, err := c.PostHostEvents(t.Context(), "s1", hostA, make([]livestream.HostEvent, livestream.MaxHostEvents+1)); err == nil {
		t.Fatal("over MaxHostEvents: no error")
	}
}

// A permission request opens at host/permissions and resolves at its own
// route, its ID one escaped path segment; the resolve's body is flat.
func TestPermissions(t *testing.T) {
	t.Parallel()
	const id = "toolu_01A:b.c-d"
	m, _, c := newHostModel(t, map[string][]hostAnswer{
		"permissions":                    {{status: 200, body: `{"request_id":"` + id + `","state":"pending"}`}},
		"permissions/" + id + "/resolve": {{status: 200, body: `{"request_id":"` + id + `","state":"allowed"}`}},
		"permissions/int-7/resolve":      {{status: 200, body: `{"request_id":"int-7","state":"expired"}`}},
	})
	st, err := c.OpenPermission(t.Context(), "s1", hostA, id, livestream.PermissionOpen{Tool: "Bash", Summary: "git push"})
	if err != nil || st != "pending" {
		t.Fatalf("open = %q, %v", st, err)
	}
	st, err = c.ResolvePermission(t.Context(), "s1", hostA, id, livestream.PermissionResolve{Decision: "allow", Via: "terminal"})
	if err != nil || st != "allowed" {
		t.Fatalf("resolve = %q, %v", st, err)
	}
	st, err = c.ResolvePermission(t.Context(), "s1", hostA, "int-7", livestream.PermissionResolve{Expired: "turn_end"})
	if err != nil || st != "expired" {
		t.Fatalf("expire = %q, %v", st, err)
	}
	sent := m.sent()
	if want := `{"host_id":"` + hostA + `","request_id":"` + id + `","open":{"tool":"Bash","summary":"git push","summary_truncated":false,"summary_redacted":false}}`; sent[0].body != want {
		t.Fatalf("open body %s", sent[0].body)
	}
	if want := `{"host_id":"` + hostA + `","decision":"allow","via":"terminal"}`; sent[1].body != want {
		t.Fatalf("resolve body %s", sent[1].body)
	}
	if want := `{"host_id":"` + hostA + `","expired":"turn_end"}`; sent[2].body != want {
		t.Fatalf("expire body %s", sent[2].body)
	}
}

// A request ID is one path segment whatever it holds: a slash or a percent
// is escaped, never a route of its own.
func TestResolvePermissionEscapesItsID(t *testing.T) {
	t.Parallel()
	m, _, c := newHostModel(t, map[string][]hostAnswer{"permissions/a%2Fb%25c/resolve": {{status: 200, body: `{"state":"denied"}`}}})
	st, err := c.ResolvePermission(t.Context(), "s1", hostA, "a/b%c", livestream.PermissionResolve{Decision: "deny", Via: "terminal"})
	if err != nil || st != "denied" {
		t.Fatalf("resolve = %q, %v (sent %+v)", st, err, m.sent())
	}
}

// An unknown request's resolve is 404 no_permission, a refusal with its
// code, not a server without the console.
func TestResolveUnknownPermission(t *testing.T) {
	t.Parallel()
	_, _, c := newHostModel(t, map[string][]hostAnswer{"permissions/r9/resolve": {problem(404, "no_permission", "no such permission request")}})
	_, err := c.ResolvePermission(t.Context(), "s1", hostA, "r9", livestream.PermissionResolve{Expired: "session_end"})
	if he, ok := errors.AsType[*livestream.HostError](err); !ok || he.Code != livestream.CodeNoPermission {
		t.Fatalf("err = %v", err)
	}
}

// ProbeToken sends the token it is given, never refreshes, and takes any
// answer but a 401, a 429 or a 5xx as the server taking the token.
func TestProbeToken(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		status   int
		want     error
		retrying bool
	}{
		{204, nil, false},
		{400, nil, false}, // host_not_registered: the token is good
		{409, nil, false},
		{401, livestream.ErrTokenRefused, false},
		{503, nil, true},
	} {
		t.Run(strconv.Itoa(tc.status), func(t *testing.T) {
			t.Parallel()
			m, creds, c := newHostModel(t, map[string][]hostAnswer{routeHeartbeat: {{status: tc.status}}})
			err := c.ProbeToken(t.Context(), "s1", hostA, "candidate")
			switch {
			case tc.retrying:
				if !livestream.Retryable(err) {
					t.Fatalf("err = %v, want a retryable one", err)
				}
			case !errors.Is(err, tc.want) || (tc.want == nil && err != nil):
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if sent := m.sent(); len(sent) != 1 || sent[0].token != "candidate" || creds.tokenRefreshes != 0 {
				t.Fatalf("sent %+v, refreshes %d", sent, creds.tokenRefreshes)
			}
		})
	}
}

func TestRetryable(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{errors.New("send request: connection refused"), true},
		{&livestream.HostError{StatusCode: 503}, true},
		{&livestream.HostError{StatusCode: 429}, true},
		{&livestream.HostError{StatusCode: 401}, true},
		{&livestream.HostError{StatusCode: 409, Code: "wrong_cell"}, true},
		{&livestream.HostError{StatusCode: 409, Code: livestream.CodeHostSuperseded}, false},
		{&livestream.HostError{StatusCode: 403, Code: livestream.CodeNotOwner}, false},
		{&livestream.HostError{StatusCode: 400, Code: "invalid_event"}, false},
		{&livestream.HostError{StatusCode: 404, Code: livestream.CodeNoLiveSession}, false},
		{fmt.Errorf("register: %w", livestream.ErrConsoleUnsupported), false},
		{fmt.Errorf("heartbeat: %w", context.Canceled), false},
	} {
		if got := livestream.Retryable(tc.err); got != tc.want {
			t.Errorf("Retryable(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
	he := &livestream.HostError{StatusCode: 503, RetryAfter: 3 * time.Second}
	if got := livestream.RetryAfterOf(fmt.Errorf("x: %w", he)); got != 3*time.Second {
		t.Fatalf("RetryAfterOf = %v", got)
	}
}

// An answer over the bound is an error retrying won't change.
func TestOversizeAnswerIsNotRetried(t *testing.T) {
	t.Parallel()
	_, _, c := newHostModel(t, map[string][]hostAnswer{"state/report": {{status: 200, body: strings.Repeat("x", 70<<10)}}})
	err := c.PostHostState(t.Context(), "s1", livestream.HostState{HostID: hostA, Phase: "ended"})
	if err == nil || livestream.Retryable(err) {
		t.Fatalf("err = %v, retryable %v", err, livestream.Retryable(err))
	}
}

// control goes on host/register and on every host/state/report: on, or
// off with its reason.
func TestHostControlOnTheWire(t *testing.T) {
	t.Parallel()
	m, _, c := newHostModel(t, map[string][]hostAnswer{
		"register":     {{status: http.StatusOK, body: `{"host_id":"` + hostA + `","web":false}`}},
		"state/report": {{status: http.StatusNoContent}},
	})
	off := &livestream.HostControl{Reason: livestream.ControlWaitingForMode}
	if _, err := c.RegisterHost(t.Context(), "s1", livestream.HostRegister{HostID: hostA, Machine: "mbp", Control: off}); err != nil {
		t.Fatal(err)
	}
	if err := c.PostHostState(t.Context(), "s1", livestream.HostState{HostID: hostA, Phase: "idle", Control: &livestream.HostControl{On: true}}); err != nil {
		t.Fatal(err)
	}
	sent := m.sent()
	if !strings.Contains(sent[0].body, `"control":{"on":false,"reason":"waiting_for_mode"}`) {
		t.Fatalf("register %s", sent[0].body)
	}
	if !strings.Contains(sent[1].body, `"control":{"on":true}`) {
		t.Fatalf("state %s", sent[1].body)
	}
}

// commandsRoute is host/commands/claim's route as the test model records
// it.
const commandsRoute = "commands/claim"

// PollCommands is a POST of host/commands/claim with a JSON body: host_id,
// wait (seconds) and, after the first poll, after (0 too); its answer
// decodes whole.
func TestPollCommands(t *testing.T) {
	t.Parallel()
	answer := `{"$schema":"https://x/schemas/LiveHostCommandsOutputBody.json","cursor":3,"commands":[` +
		`{"seq":3,"kind":"stop","body":{"turn_id":"t1"},"created_at":"2026-12-05T10:00:00.000Z","age_ms":12}]}`
	m, _, c := newHostModel(t, map[string][]hostAnswer{commandsRoute: {{status: 200, body: answer}}})
	got, err := c.PollCommands(t.Context(), "s1", hostA, 0, false, 20*time.Second)
	if err != nil || got.Cursor != 3 || len(got.Commands) != 1 || got.Commands[0].Kind != livestream.CommandStop ||
		string(got.Commands[0].Body) != `{"turn_id":"t1"}` {
		t.Fatalf("PollCommands = %+v, %v", got, err)
	}
	if _, err := c.PollCommands(t.Context(), "s1", hostA, 3, true, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PollCommands(t.Context(), "s1", hostA, 0, true, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	sent := m.sent()
	want := []map[string]any{
		{"host_id": hostA, "wait": 20.0},
		{"host_id": hostA, "after": 3.0, "wait": 0.0},
		{"host_id": hostA, "after": 0.0, "wait": 5.0},
	}
	for i, w := range want {
		var body map[string]any
		if err := json.Unmarshal([]byte(sent[i].body), &body); err != nil || sent[i].method != http.MethodPost ||
			sent[i].query != "" || !reflect.DeepEqual(body, w) {
			t.Fatalf("poll %d: %+v (%v), want POST %v", i, sent[i], err, w)
		}
	}
}

// A server without host/commands/claim (404 without a console code, or
// 405) is
// ErrConsoleUnsupported. A cell that doesn't hold the repo is not: the
// call refreshes its target once, as the POSTs do, and a second "not in
// this region" is ErrRepoElsewhere. Other refusals keep their code.
func TestPollCommandsRefusals(t *testing.T) {
	t.Parallel()
	region := problem(404, "not_found", "repo not in this region (locate it via /me's jurisdiction)")
	for _, tc := range []struct {
		name        string
		answers     []hostAnswer
		unsupported bool
		elsewhere   bool
		code        string
		refreshes   int
	}{
		{"a server without host/commands/claim", []hostAnswer{{status: 404, body: `404 page not found`}}, true, false, "", 0},
		{"a server without host/commands/claim", []hostAnswer{problem(404, "not_found", "no such route")}, true, false, "", 0},
		{"a path with only POSTs", []hostAnswer{{status: 405}}, true, false, "", 0},
		{"a cell without the repo, twice", []hostAnswer{region, region}, false, true, "", 1},
		{"a cursor out of bounds", []hostAnswer{problem(400, "invalid_cursor", "bad after")}, false, false, livestream.CodeInvalidCursor, 0},
		{"another host took over", []hostAnswer{problem(409, "host_superseded", "replaced")}, false, false, livestream.CodeHostSuperseded, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, creds, c := newHostModel(t, map[string][]hostAnswer{commandsRoute: tc.answers})
			_, err := c.PollCommands(t.Context(), "s1", hostA, 0, false, time.Second)
			if got := errors.Is(err, livestream.ErrConsoleUnsupported); got != tc.unsupported {
				t.Fatalf("unsupported = %v (%v)", got, err)
			}
			if got := errors.Is(err, livestream.ErrRepoElsewhere); got != tc.elsewhere {
				t.Fatalf("elsewhere = %v (%v)", got, err)
			}
			if tc.code != "" {
				if he, ok := errors.AsType[*livestream.HostError](err); !ok || he.Code != tc.code {
					t.Fatalf("err = %v, want code %q", err, tc.code)
				}
			}
			creds.mu.Lock()
			got := creds.targetRefresh
			creds.mu.Unlock()
			if got != tc.refreshes {
				t.Fatalf("%d target refreshes, want %d", got, tc.refreshes)
			}
		})
	}
}

// The answer's claimed prompts decode with their text; a Stop names a
// turn or a prompt.
func TestPollCommandsClaimed(t *testing.T) {
	t.Parallel()
	answer := `{"cursor":4,"claimed":[{"seq":5,"text":"fix the build\nnow"}],` +
		`"commands":[{"seq":4,"kind":"stop","body":{"prompt_seq":2},"created_at":"2026-12-05T10:00:00.000Z"}]}`
	_, _, c := newHostModel(t, map[string][]hostAnswer{commandsRoute: {{status: 200, body: answer}}})
	got, err := c.PollCommands(t.Context(), "s1", hostA, 3, true, 0)
	if err != nil || len(got.Claimed) != 1 || got.Claimed[0] != (livestream.HostPrompt{Seq: 5, Text: "fix the build\nnow"}) {
		t.Fatalf("PollCommands = %+v, %v", got, err)
	}
	var stop livestream.StopBody
	if err := json.Unmarshal(got.Commands[0].Body, &stop); err != nil || stop.PromptSeq != 2 || stop.TurnID != "" {
		t.Fatalf("stop %+v %v", stop, err)
	}
}

// The console's routes are addressed by the repo's repo_ group id, which
// the host reads once from the repo's metadata (GET /api/v1/repos/<the
// placement>), with the client's token: the target names the placement
// only.
func TestHostRoutesUseTheRepoGroupID(t *testing.T) {
	t.Parallel()
	m, _, c := newHostModel(t, map[string][]hostAnswer{routeRegister: {{status: 200, body: `{"host_id":"` + hostA + `","web":false}`}},
		routeHeartbeat: {{status: 204}}})
	if _, err := c.RegisterHost(t.Context(), "s1", livestream.HostRegister{HostID: hostA, Machine: "mbp"}); err != nil {
		t.Fatal(err)
	}
	if err := c.Heartbeat(t.Context(), "s1", hostA); err != nil {
		t.Fatal(err)
	}
	metas := m.metaReads()
	if len(metas) != 1 || metas[0].path != "/api/v1/repos/"+testRepo || metas[0].token != goodToken {
		t.Fatalf("metadata reads %+v, want one of /api/v1/repos/%s with the token", metas, testRepo)
	}
	for _, req := range m.sent() {
		if want := "/api/v1/repos/repo_" + testGroup + "/stream/sessions/s1/host/" + req.route; req.path != want {
			t.Fatalf("path %s, want %s", req.path, want)
		}
	}
}

// The metadata read is entire-api's repoMeta as it registers it (repos.go:
// GET /repos/{repo_id} on the v1 API, mounted at /api/v1, taking a
// placement ULID): a GET of /api/v1/repos/<placement> with no query or
// body, the bearer token and JSON accepted. The route isn't on v0 with the
// stream's: a read there is a 404, which failed every --console start.
func TestRepoMetadataReadIsEntireAPIsRoute(t *testing.T) {
	t.Parallel()
	type seen struct {
		method, path, query string
		header              http.Header
		body                []byte
	}
	var mu sync.Mutex
	var reqs []seen
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body) //nolint:errcheck // a test model
		mu.Lock()
		reqs = append(reqs, seen{r.Method, r.URL.EscapedPath(), r.URL.RawQuery, r.Header.Clone(), body})
		mu.Unlock()
		if r.Method == http.MethodGet {
			writeString(w, `{"id":"`+testRepo+`","repo_group_id":"`+testGroup+`"}`)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	c := livestream.NewClient(livestream.Config{Credentials: &fakeCreds{token: goodToken, apiURL: srv.URL + "/", repoID: testRepo}})
	t.Cleanup(c.Close)
	if err := c.Heartbeat(t.Context(), "s1", hostA); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(reqs) != 2 {
		t.Fatalf("%d requests, want the metadata read and the heartbeat", len(reqs))
	}
	got := reqs[0]
	if got.method != http.MethodGet || got.path != "/api/v1/repos/"+testRepo || got.query != "" || len(got.body) != 0 {
		t.Fatalf("metadata read %s %s?%s (body %q), want GET /api/v1/repos/%s", got.method, got.path, got.query, got.body, testRepo)
	}
	if a, acc, ct := got.header.Get("Authorization"), got.header.Get("Accept"), got.header.Get("Content-Type"); a != "Bearer "+goodToken || acc != "application/json" || ct != "" {
		t.Fatalf("metadata read headers %v", got.header)
	}
}

// The group comes from the metadata's id when that is already the repo_
// form, else from its repo_group_id; an answer naming neither is a
// refusal retrying won't change, and no host route is called.
func TestRepoGroupFromTheMetadata(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, body, want string
	}{
		{"the public id", `{"id":"repo_01JG000000000000000000000Z","repo_group_id":"01JG0000000000000000000XXX"}`, "repo_01JG000000000000000000000Z"},
		{"the group field", `{"id":"` + testRepo + `","repo_group_id":"01jg0000000000000000000grp"}`, "repo_" + testGroup},
		{"neither", `{"id":"` + testRepo + `"}`, ""},
		{"a group that isn't a ULID", `{"id":"` + testRepo + `","repo_group_id":"../x"}`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m, _, c := newHostModel(t, map[string][]hostAnswer{"meta": {{status: 200, body: tc.body}}, routeHeartbeat: {{status: 204}}})
			err := c.Heartbeat(t.Context(), "s1", hostA)
			sent := m.sent()
			if tc.want == "" {
				if err == nil || livestream.Retryable(err) || len(sent) != 0 {
					t.Fatalf("err = %v (retryable %v), sent %d", err, livestream.Retryable(err), len(sent))
				}
				return
			}
			if err != nil || len(sent) != 1 || !strings.HasPrefix(sent[0].path, "/api/v1/repos/"+tc.want+"/") {
				t.Fatalf("err = %v, sent %+v, want the routes under %s", err, sent, tc.want)
			}
		})
	}
}

// A failed metadata read is the host call's failure, retryable as its
// status is, and never taken for a server without the console.
func TestRepoGroupReadFails(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		answer    hostAnswer
		retryable bool
	}{
		{hostAnswer{status: 503}, true},
		{problem(404, "not_found", "repo not found"), false},
		{problem(403, "forbidden", "no access"), false},
	} {
		t.Run(strconv.Itoa(tc.answer.status), func(t *testing.T) {
			t.Parallel()
			m, _, c := newHostModel(t, map[string][]hostAnswer{"meta": {tc.answer}, routeRegister: {{status: 200, body: `{"host_id":"` + hostA + `","web":false}`}}})
			_, err := c.RegisterHost(t.Context(), "s1", livestream.HostRegister{HostID: hostA, Machine: "mbp"})
			if err == nil || errors.Is(err, livestream.ErrConsoleUnsupported) || livestream.Retryable(err) != tc.retryable {
				t.Fatalf("err = %v, retryable %v", err, livestream.Retryable(err))
			}
			if len(m.sent()) != 0 {
				t.Fatalf("sent %+v before the group was known", m.sent())
			}
		})
	}
	// A later call reads it again: only a group read is kept.
	m, _, c := newHostModel(t, map[string][]hostAnswer{"meta": {{status: 503}, {status: 200, body: `{"id":"` + testRepo + `","repo_group_id":"` + testGroup + `"}`}},
		routeHeartbeat: {{status: 204}}})
	if err := c.Heartbeat(t.Context(), "s1", hostA); err == nil {
		t.Fatal("a 503 read: no error")
	}
	if err := c.Heartbeat(t.Context(), "s1", hostA); err != nil || len(m.metaReads()) != 2 {
		t.Fatalf("err = %v, metadata reads %d", err, len(m.metaReads()))
	}
}

// entire-api's 400 repo_group_id_required (a console route addressed by
// anything but a repo_ group id) is a clear refusal, never retried.
func TestRepoGroupIDRequired(t *testing.T) {
	t.Parallel()
	_, _, c := newHostModel(t, map[string][]hostAnswer{routeRegister: {problem(400, livestream.CodeRepoGroupIDRequired, "this route addresses a repo by its repo_ group id")}})
	_, err := c.RegisterHost(t.Context(), "s1", livestream.HostRegister{HostID: hostA, Machine: "mbp"})
	if !errors.Is(err, livestream.ErrRepoGroupIDRequired) || errors.Is(err, livestream.ErrConsoleUnsupported) || livestream.Retryable(err) {
		t.Fatalf("err = %v", err)
	}
	if he, ok := errors.AsType[*livestream.HostError](err); !ok || he.Code != livestream.CodeRepoGroupIDRequired {
		t.Fatalf("err = %#v", err)
	}
}

// ProbeToken, the login wait's, reads the group with the token it is
// given when none is known yet: a 401 there is the token refused, and
// nothing refreshes.
func TestProbeTokenReadsTheGroupWithItsToken(t *testing.T) {
	t.Parallel()
	m, creds, c := newHostModel(t, map[string][]hostAnswer{"meta": {{status: 401}}})
	if err := c.ProbeToken(t.Context(), "s1", hostA, "candidate"); !errors.Is(err, livestream.ErrTokenRefused) {
		t.Fatalf("err = %v", err)
	}
	if metas := m.metaReads(); len(metas) != 1 || metas[0].token != "candidate" || len(m.sent()) != 0 || creds.tokenRefreshes != 0 {
		t.Fatalf("metadata reads %+v, sent %d, refreshes %d", metas, len(m.sent()), creds.tokenRefreshes)
	}
	m, _, c = newHostModel(t, map[string][]hostAnswer{routeHeartbeat: {{status: 204}}})
	if err := c.ProbeToken(t.Context(), "s1", hostA, "candidate"); err != nil {
		t.Fatal(err)
	}
	if sent := m.sent(); len(sent) != 1 || sent[0].token != "candidate" || !strings.Contains(sent[0].path, "/repo_"+testGroup+"/") {
		t.Fatalf("sent %+v", sent)
	}
}

func TestPollMetadataFailureIsNotAnUnsupportedRoute(t *testing.T) {
	t.Parallel()
	for _, status := range []int{404, 405} {
		m, _, c := newHostModel(t, map[string][]hostAnswer{"meta": {{status: status}}})
		_, err := c.PollCommands(t.Context(), "s1", hostA, 0, false, time.Second)
		he, ok := errors.AsType[*livestream.HostError](err)
		if !ok || he.StatusCode != status || errors.Is(err, livestream.ErrConsoleUnsupported) || len(m.sent()) != 0 {
			t.Fatalf("metadata %d: got %v, calls %v", status, err, m.sent())
		}
	}
}

func TestOversizeRefusalKeepsHTTPPolicy(t *testing.T) {
	t.Parallel()
	large := strings.Repeat("proxy error", 7000)
	for _, status := range []int{408, 429, 500, 503} {
		_, _, c := newHostModel(t, map[string][]hostAnswer{routeHeartbeat: {{status: status, body: large, header: map[string]string{"Retry-After": "7"}}}})
		err := c.Heartbeat(t.Context(), "s1", hostA)
		he, ok := errors.AsType[*livestream.HostError](err)
		if !ok || he.StatusCode != status || !livestream.Retryable(err) || strings.Contains(err.Error(), "proxy error") {
			t.Fatalf("oversized %d: %v", status, err)
		}
		if (status == 429 || status == 503) && he.RetryAfter != 7*time.Second {
			t.Fatalf("oversized %d: retry after %v", status, he.RetryAfter)
		}
	}
	m, creds, c := newHostModel(t, map[string][]hostAnswer{routeHeartbeat: {{status: 401, body: large}, {status: 204}}})
	if err := c.Heartbeat(t.Context(), "s1", hostA); err != nil || creds.tokenRefreshes != 1 || len(m.sent()) != 2 {
		t.Fatalf("oversized 401: %v, refreshes %d, calls %d", err, creds.tokenRefreshes, len(m.sent()))
	}
}
