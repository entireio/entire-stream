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
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// hostModel answers the console's host routes from a script: each request
// gets the next answer for its route (the last one repeats), and every
// request is recorded.
type hostModel struct {
	mu       sync.Mutex
	answers  map[string][]hostAnswer // by route
	requests []hostRequest
}

type hostAnswer struct {
	status int
	body   string
	header map[string]string
}

type hostRequest struct {
	route, token, body string
	method, query      string
}

func (m *hostModel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	data, _ := io.ReadAll(r.Body) //nolint:errcheck // a test model
	route := r.URL.Path[strings.LastIndex(r.URL.Path, "/host/")+len("/host/"):]
	m.mu.Lock()
	m.requests = append(m.requests, hostRequest{route: route, token: strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "),
		body: string(data), method: r.Method, query: r.URL.RawQuery})
	answers := m.answers[route]
	a := hostAnswer{status: http.StatusNotFound}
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

func (m *hostModel) sent() []hostRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]hostRequest(nil), m.requests...)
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
	hostA         = "01JF0000000000000000000000"
	routeRegister = "register"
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

func TestRegisterHostRefusals(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		answer      hostAnswer
		unsupported bool
		code        string
		machine     string
	}{
		{"another host online", hostAnswer{status: 409, body: `{"error":"running","code":"already_running","machine":"mini"}`}, false, livestream.CodeAlreadyRunning, "mini"},
		{"no session yet", hostAnswer{status: 404, body: `{"error":"no session","code":"no_live_session"}`}, false, livestream.CodeNoLiveSession, ""},
		{"a server without the console", hostAnswer{status: 404, body: `404 page not found`}, true, "", ""},
		{"a route without POST", hostAnswer{status: 405}, true, "", ""},
		{"someone else's session", hostAnswer{status: 403, body: `{"error":"not yours","code":"not_owner"}`}, false, livestream.CodeNotOwner, ""},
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
			if !ok || he.Code != tc.code || he.Machine != tc.machine {
				t.Fatalf("err = %v, want code %q machine %q", err, tc.code, tc.machine)
			}
		})
	}
}

// entire-api's 404 for a repo its cell doesn't hold (no code, only its
// message says it) is no missing route: the host refreshes the target once
// and registers there; if the refreshed target's cell doesn't hold it
// either, the answer is ErrRepoElsewhere, not ErrConsoleUnsupported.
func TestRegisterHostNotInRegion(t *testing.T) {
	t.Parallel()
	const elsewhere = `{"error":"repo not in this region (locate it via /me's jurisdiction)"}`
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
	for _, body := range []string{elsewhere, `{"error":"Repo Not In This Region"}`} {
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
	m, creds, c := newHostModel(t, map[string][]hostAnswer{"heartbeat": {{status: 401}, {status: 409, body: `{"error":"x","code":"wrong_cell"}`}, {status: 204}}})
	creds.afterRefresh = "fresh"
	if err := c.Heartbeat(t.Context(), "s1", hostA); err != nil {
		t.Fatal(err)
	}
	sent := m.sent()
	if len(sent) != 3 || sent[2].token != "fresh" || creds.tokenRefreshes != 1 || creds.targetRefresh != 1 {
		t.Fatalf("sent %+v, token refreshes %d, target refreshes %d", sent, creds.tokenRefreshes, creds.targetRefresh)
	}
}

// host/state always carries the turn (null when none), the terminals, the
// lists ([] when empty) and the last error (null clears it).
func TestPostHostStateBody(t *testing.T) {
	t.Parallel()
	m, _, c := newHostModel(t, map[string][]hostAnswer{"state": {{status: 204}}})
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

func TestPermissions(t *testing.T) {
	t.Parallel()
	m, _, c := newHostModel(t, map[string][]hostAnswer{"permissions": {
		{status: 200, body: `{"request_id":"r1","state":"pending"}`},
		{status: 200, body: `{"request_id":"r1","state":"allowed"}`},
	}})
	st, err := c.OpenPermission(t.Context(), "s1", hostA, "r1", livestream.PermissionOpen{Tool: "Bash", Summary: "git push"})
	if err != nil || st != "pending" {
		t.Fatalf("open = %q, %v", st, err)
	}
	st, err = c.ResolvePermission(t.Context(), "s1", hostA, "r1", livestream.PermissionResolve{Decision: "allow", Via: "terminal"})
	if err != nil || st != "allowed" {
		t.Fatalf("resolve = %q, %v", st, err)
	}
	sent := m.sent()
	if want := `{"host_id":"` + hostA + `","request_id":"r1","open":{"tool":"Bash","summary":"git push","summary_truncated":false,"summary_redacted":false}}`; sent[0].body != want {
		t.Fatalf("open body %s", sent[0].body)
	}
	if want := `{"host_id":"` + hostA + `","request_id":"r1","resolve":{"decision":"allow","via":"terminal"}}`; sent[1].body != want {
		t.Fatalf("resolve body %s", sent[1].body)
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
			m, creds, c := newHostModel(t, map[string][]hostAnswer{"heartbeat": {{status: tc.status}}})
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
	_, _, c := newHostModel(t, map[string][]hostAnswer{"state": {{status: 200, body: strings.Repeat("x", 70<<10)}}})
	err := c.PostHostState(t.Context(), "s1", livestream.HostState{HostID: hostA, Phase: "ended"})
	if err == nil || livestream.Retryable(err) {
		t.Fatalf("err = %v, retryable %v", err, livestream.Retryable(err))
	}
}

// control goes on host/register and on every host/state: on, or off with
// its reason.
func TestHostControlOnTheWire(t *testing.T) {
	t.Parallel()
	m, _, c := newHostModel(t, map[string][]hostAnswer{
		"register": {{status: http.StatusOK, body: `{"host_id":"` + hostA + `","web":false}`}},
		"state":    {{status: http.StatusNoContent}},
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

// commandsRoute is host/commands' route as the test model records it.
const commandsRoute = "commands"

// PollCommands is a GET of host/commands with host_id, wait (seconds) and,
// after the first poll, after; its answer decodes whole.
func TestPollCommands(t *testing.T) {
	t.Parallel()
	answer := `{"$schema":"https://x/schemas/LiveHostCommandsOutputBody.json","cursor":3,"commands":[` +
		`{"seq":3,"kind":"stop","body":{"turn_id":"t1"},"created_at":"2026-12-05T10:00:00.000Z"}]}`
	m, _, c := newHostModel(t, map[string][]hostAnswer{commandsRoute: {{status: 200, body: answer}}})
	got, err := c.PollCommands(t.Context(), "s1", hostA, 0, false, 20*time.Second)
	if err != nil || got.Cursor != 3 || len(got.Commands) != 1 || got.Commands[0].Kind != livestream.CommandStop ||
		string(got.Commands[0].Body) != `{"turn_id":"t1"}` {
		t.Fatalf("PollCommands = %+v, %v", got, err)
	}
	if _, err := c.PollCommands(t.Context(), "s1", hostA, 3, true, 0); err != nil {
		t.Fatal(err)
	}
	sent := m.sent()
	if sent[0].method != http.MethodGet || sent[0].query != "host_id="+hostA+"&wait=20" || sent[0].body != "" {
		t.Fatalf("first poll %+v", sent[0])
	}
	if sent[1].query != "after=3&host_id="+hostA+"&wait=0" {
		t.Fatalf("second poll %+v", sent[1])
	}
}

// A server without host/commands (404 without a code, or 405) is
// ErrConsoleUnsupported. A cell that doesn't hold the repo is not: the
// call refreshes its target once, as the POSTs do, and a second "not in
// this region" is ErrRepoElsewhere. Other refusals keep their code.
func TestPollCommandsRefusals(t *testing.T) {
	t.Parallel()
	region := hostAnswer{status: 404, body: `{"error":"repo not in this region (locate it via /me's jurisdiction)"}`}
	for _, tc := range []struct {
		name        string
		answers     []hostAnswer
		unsupported bool
		elsewhere   bool
		code        string
		refreshes   int
	}{
		{"a server without host/commands", []hostAnswer{{status: 404, body: `404 page not found`}}, true, false, "", 0},
		{"a path with only POSTs", []hostAnswer{{status: 405}}, true, false, "", 0},
		{"a cell without the repo, twice", []hostAnswer{region, region}, false, true, "", 1},
		{"a cursor out of bounds", []hostAnswer{{status: 400, body: `{"error":"bad after","code":"invalid_cursor"}`}}, false, false, livestream.CodeInvalidCursor, 0},
		{"another host took over", []hostAnswer{{status: 409, body: `{"error":"replaced","code":"host_superseded"}`}}, false, false, livestream.CodeHostSuperseded, 0},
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
