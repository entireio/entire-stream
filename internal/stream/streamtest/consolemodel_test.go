//nolint:goconst // the tests' literal inputs and outputs, as written
package streamtest

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// The console wire fixtures (testdata/console_wire, copied byte for byte
// from entire-api: see SOURCE and README.md), replayed against the model:
// it answers each flow exactly as entire-api's real handlers do.

type wireFlow struct {
	Name    string     `json:"name"`
	Session string     `json:"session"`
	Steps   []wireStep `json:"steps"`
}

type wireStep struct {
	AdvanceS float64 `json:"advance_s"`
	As       string  `json:"as"`
	Request  *struct {
		Method string          `json:"method"`
		Path   string          `json:"path"`
		Body   json.RawMessage `json:"body"`
	} `json:"request"`
	Response *struct {
		Status int             `json:"status"`
		Body   json.RawMessage `json:"body"`
	} `json:"response"`
}

func TestModelAnswersTheWireFixtures(t *testing.T) {
	t.Parallel()
	files, err := filepath.Glob("testdata/console_wire/*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("fixtures: %v %v", files, err)
	}
	for _, file := range files {
		t.Run(strings.TrimSuffix(filepath.Base(file), ".json"), func(t *testing.T) {
			t.Parallel()
			raw, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			var flow wireFlow
			if err := json.Unmarshal(raw, &flow); err != nil {
				t.Fatalf("%s: %v", file, err)
			}
			replay(t, flow)
		})
	}
}

func replay(t *testing.T, flow wireFlow) {
	t.Helper()
	m, url := NewModel(t, "owner-token")
	m.SetToken("teammate-token", Teammate)
	m.SetToken("no-push-token", NoPush)
	tokens := map[string]string{"": "owner-token", Owner: "owner-token", Teammate: "teammate-token", NoPush: "no-push-token"}
	const session = "3f2c9a10-5b7e-4c1d-9e8f-0a1b2c3d4e5f"
	if flow.Session != "absent" {
		m.OpenSession(session, Owner)
	}
	now := m.now
	vars := strings.NewReplacer("{{host_a}}", mintULID(t, now.Add(time.Hour)), "{{host_b}}", mintULID(t, now.Add(-time.Hour)),
		"{{host_c}}", mintULID(t, now))
	for i, step := range flow.Steps {
		m.Advance(time.Duration(step.AdvanceS * float64(time.Second)))
		if step.Request == nil {
			continue
		}
		token, ok := tokens[step.As]
		if !ok || step.Response == nil {
			t.Fatalf("step %d: principal %q, response %v", i, step.As, step.Response)
		}
		path := url + "/api/v0/repos/" + repoID + "/stream/sessions/" + session + "/" + vars.Replace(step.Request.Path)
		req, err := http.NewRequestWithContext(t.Context(), step.Request.Method, path, bytes.NewReader([]byte(vars.Replace(string(step.Request.Body)))))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		got, _ := io.ReadAll(res.Body) //nolint:errcheck // compared below
		_ = res.Body.Close()
		want := step.Response
		if res.StatusCode != want.Status {
			t.Fatalf("step %d %s: status %d (%s), want %d", i, step.Request.Path, res.StatusCode, got, want.Status)
		}
		if res.StatusCode == http.StatusNoContent && len(got) != 0 {
			t.Fatalf("step %d: 204 with a body %s", i, got)
		}
		if len(want.Body) == 0 {
			continue
		}
		var w, g any
		if err := json.Unmarshal([]byte(vars.Replace(string(want.Body))), &w); err != nil {
			t.Fatalf("step %d: expected body: %v", i, err)
		}
		if err := json.Unmarshal(got, &g); err != nil {
			t.Fatalf("step %d: body %s: %v", i, got, err)
		}
		if err := matchWire("body", w, g); err != nil {
			t.Fatalf("step %d %s: %v\n got %s", i, step.Request.Path, err, got)
		}
	}
}

// matchWire compares a decoded answer with an expected one, with the
// fixtures' wildcards (README.md), as entire-api's replay does.
func matchWire(at string, want, got any) error {
	switch w := want.(type) {
	case string:
		switch w {
		case "{{any}}":
			return nil
		case "{{string}}":
			if _, ok := got.(string); ok {
				return nil
			}
			return fmt.Errorf("%s: %v is not a string", at, got)
		case "{{number}}":
			if _, ok := got.(float64); ok {
				return nil
			}
			return fmt.Errorf("%s: %v is not a number", at, got)
		case "{{timestamp}}":
			if s, ok := got.(string); ok {
				if _, err := time.Parse(time.RFC3339Nano, s); err == nil {
					return nil
				}
			}
			return fmt.Errorf("%s: %v is not an RFC 3339 time", at, got)
		}
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			return fmt.Errorf("%s: %v is not an object", at, got)
		}
		if _, ok := g["$schema"]; ok {
			g = maps.Clone(g)
			delete(g, "$schema")
		}
		wk, gk := slices.Sorted(maps.Keys(w)), slices.Sorted(maps.Keys(g))
		if !slices.Equal(wk, gk) {
			return fmt.Errorf("%s: keys %v, want %v", at, gk, wk)
		}
		for _, k := range wk {
			if err := matchWire(at+"."+k, w[k], g[k]); err != nil {
				return err
			}
		}
		return nil
	case []any:
		g, ok := got.([]any)
		if !ok || len(g) != len(w) {
			return fmt.Errorf("%s: %v, want %d items", at, got, len(w))
		}
		for i := range w {
			if err := matchWire(fmt.Sprintf("%s[%d]", at, i), w[i], g[i]); err != nil {
				return err
			}
		}
		return nil
	}
	if !reflect.DeepEqual(want, got) {
		return fmt.Errorf("%s: %v, want %v", at, got, want)
	}
	return nil
}

// mintULID is a ULID with at's time, as a host on a clock at at mints its
// host_id.
func mintULID(t *testing.T, at time.Time) string {
	t.Helper()
	const alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
	var b [16]byte
	ms := uint64(at.UnixMilli())
	for i := range 6 {
		b[i] = byte(ms >> (40 - 8*i))
	}
	if _, err := rand.Read(b[6:]); err != nil {
		t.Fatal(err)
	}
	n := new(big.Int).SetBytes(b[:]) // 128 bits: 26 base-32 digits, the first at most 7
	out := make([]byte, 26)
	for i := 25; i >= 0; i-- {
		out[i] = alphabet[new(big.Int).And(n, big.NewInt(31)).Int64()]
		n.Rsh(n, 5)
	}
	return string(out)
}

// The wildcards and exact keys hold the model to the fixtures: a changed
// value is caught.
func TestMatchWireCatchesDrift(t *testing.T) {
	t.Parallel()
	want := map[string]any{"error": "{{string}}", "code": "already_running", "machine": "mbp"}
	if err := matchWire("body", want, map[string]any{"error": "x", "code": "already_running", "machine": "mini"}); err == nil {
		t.Fatal("a different machine matched")
	}
	if err := matchWire("body", want, map[string]any{"error": "x", "code": "already_running"}); err == nil {
		t.Fatal("a missing key matched")
	}
	if err := matchWire("body", map[string]any{"web": false}, map[string]any{"$schema": "s", "web": false}); err != nil {
		t.Fatal(err)
	}
	if id := mintULID(t, time.Now()); len(id) != 26 || !ulidPattern.MatchString(id) {
		t.Fatalf("ulid %s", id)
	}
}

// session.cleared is refused, as entire-api refuses it: the console never
// posts it.
func TestModelRefusesSessionCleared(t *testing.T) {
	t.Parallel()
	replay(t, wireFlow{Steps: []wireStep{
		step(t, `{"request": {"method": "POST", "path": "host/register", "body": {"host_id": "{{host_a}}", "machine": "mbp"}},
			"response": {"status": 200, "body": {"host_id": "{{host_a}}", "web": false}}}`),
		step(t, `{"request": {"method": "POST", "path": "host/events", "body": {"host_id": "{{host_a}}", "events": [{"key": "c1", "kind": "session.cleared", "body": {"next_session_id": "7a2d3b9f-5c4e-4f6a-8b7c-2d3e4f5a6b7c"}}]}},
			"response": {"status": 400, "body": {"error": "{{string}}", "code": "invalid_event", "detail": "events[0]"}}}`),
	}})
}

func step(t *testing.T, s string) wireStep {
	t.Helper()
	var x wireStep
	if err := json.Unmarshal([]byte(s), &x); err != nil {
		t.Fatal(err)
	}
	return x
}

// The model keeps a host's control as entire-api does: register answers it
// as web; state changes it; absent keeps it; on with a reason, or off
// without one, is 400 invalid_body; a reason outside the enum 422; a host
// that never sent it is not_supported.
func TestModelKeepsControl(t *testing.T) {
	t.Parallel()
	m, url := NewModel(t, "owner-token")
	m.OpenSession(modelSessionID, Owner)
	host := mintULID(t, m.now)
	post := func(route, body string) (int, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url+"/api/v0/repos/"+repoID+"/stream/sessions/"+modelSessionID+"/host/"+route, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer owner-token")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, _ := io.ReadAll(res.Body) //nolint:errcheck // compared below
		return res.StatusCode, string(data)
	}
	if status, body := post("register", `{"host_id":"`+host+`","machine":"mbp"}`); status != http.StatusOK || !strings.Contains(body, `"web":false`) {
		t.Fatalf("register: %d %s", status, body)
	}
	if on, reason := m.Control(modelSessionID); on || reason != "not_supported" {
		t.Fatalf("never reported: %v %q", on, reason)
	}
	post("state", `{"host_id":"`+host+`","phase":"idle","control":{"on":false,"reason":"unknown_mode"}}`)
	if on, reason := m.Control(modelSessionID); on || reason != "unknown_mode" {
		t.Fatalf("unknown_mode: %v %q", on, reason)
	}
	post("state", `{"host_id":"`+host+`","phase":"idle","control":{"on":true}}`)
	post("state", `{"host_id":"`+host+`","phase":"idle"}`)
	if on, _ := m.Control(modelSessionID); !on {
		t.Fatal("absent control must keep it")
	}
	for bad, status := range map[string]int{`{"on":true,"reason":"bypass"}`: 400, `{"on":false}`: 400, `{"on":false,"reason":"sleepy"}`: 422} {
		if got, body := post("state", `{"host_id":"`+host+`","phase":"idle","control":`+bad+`}`); got != status {
			t.Fatalf("control %s: %d %s, want %d", bad, got, body, status)
		}
	}
	if status, body := post("register", `{"host_id":"`+host+`","machine":"mbp"}`); status != http.StatusOK || !strings.Contains(body, `"web":true`) {
		t.Fatalf("register retry: %d %s", status, body)
	}
}

// pageClient is a test's own calls of the model as the owner: a host's
// and the page's. (consolemodel_reject_test.go's modelClient posts a
// host's only.)
type pageClient struct {
	t   *testing.T
	url string
}

// send makes one call; safe from any goroutine (no t.Fatal).
func (c pageClient) send(method, path, body string) (int, string, error) {
	req, err := http.NewRequestWithContext(c.t.Context(), method, c.url+"/api/v0/repos/"+repoID+"/stream/sessions/"+modelSessionID+"/"+path, strings.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Authorization", "Bearer owner-token")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	return res.StatusCode, strings.TrimSpace(string(data)), err
}

// do makes one call from the test's goroutine.
func (c pageClient) do(method, path, body string) (int, string) {
	c.t.Helper()
	status, answer, err := c.send(method, path, body)
	if err != nil {
		c.t.Fatal(err)
	}
	return status, answer
}

// A parked poll answers as soon as the page writes; Parked counts it while
// it waits.
func TestModelPollWakesOnAPageWrite(t *testing.T) {
	t.Parallel()
	m, url := NewModel(t, "owner-token")
	m.OpenSession(modelSessionID, Owner)
	c := pageClient{t, url}
	host := mintULID(t, m.now)
	c.do("POST", "host/register", `{"host_id":"`+host+`","machine":"mbp","control":{"on":true}}`)
	c.do("POST", "host/state", `{"host_id":"`+host+`","phase":"active","turn_id":"t1"}`)
	got := make(chan string, 1)
	go func() { // no t.Fatal off the test's goroutine: the error goes to the channel
		_, body, err := c.send("GET", "host/commands?host_id="+host+"&wait=20", "")
		if err != nil {
			body = err.Error()
		}
		got <- body
	}()
	WaitFor(t, "the poll to park", func() bool { return m.Parked(modelSessionID) == 1 })
	if status, body := c.do("POST", "console/stop", `{"turn_id":"t1"}`); status != 200 || !strings.Contains(body, `"seq":1`) {
		t.Fatalf("stop: %d %s", status, body)
	}
	select {
	case body := <-got:
		if !strings.Contains(body, `"cursor":1`) || !strings.Contains(body, `"kind":"stop"`) {
			t.Fatalf("poll: %s", body)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the parked poll didn't wake")
	}
}

// NoCommands is a console server from before web control (trail A):
// host/commands is a 404 without a code. ElsewhereCommands makes the next n
// polls a cell that doesn't hold the repo.
func TestModelCommandKnobs(t *testing.T) {
	t.Parallel()
	m, url := NewModel(t, "owner-token")
	m.OpenSession(modelSessionID, Owner)
	c := pageClient{t, url}
	host := mintULID(t, m.now)
	c.do("POST", "host/register", `{"host_id":"`+host+`","machine":"mbp"}`)
	m.ElsewhereCommands(1)
	if status, body := c.do("GET", "host/commands?host_id="+host+"&wait=0", ""); status != 404 || !strings.Contains(body, "not in this region") {
		t.Fatalf("elsewhere: %d %s", status, body)
	}
	if status, _ := c.do("GET", "host/commands?host_id="+host+"&wait=0", ""); status != 200 {
		t.Fatalf("after: %d", status)
	}
	m.NoCommands()
	if status, body := c.do("GET", "host/commands?host_id="+host+"&wait=0", ""); status != 404 || strings.Contains(body, "code") {
		t.Fatalf("no commands: %d %s", status, body)
	}
}

// The page's writes and the poll as Appendix B1 has them, until entire-api's
// B1 fixtures pin them: web_off with the host's reason (End accepted in
// watch-only, not from a host that can't take it); Stop of a turn that
// isn't running queues nothing; a poll lists each queued command, refuses
// an after it never answered, and passing the cursor marks them delivered;
// a host that settles offline expires what it was never sent, and a new
// host starts at the cursor.
func TestModelPageWritesAndThePoll(t *testing.T) {
	t.Parallel()
	m, url := NewModel(t, "owner-token")
	m.OpenSession(modelSessionID, Owner)
	c := pageClient{t, url}
	expect := c.expect
	host := mintULID(t, m.now)
	expect("no host", "POST", "console/end", "", 409, `"code":"host_offline"`)
	c.do("POST", "host/register", `{"host_id":"`+host+`","machine":"mbp"}`)
	expect("an A host's stop", "POST", "console/stop", `{"turn_id":"t1"}`, 409, `"code":"web_off"`, `"reason":"not_supported"`)
	expect("an A host's end", "POST", "console/end", "", 409, `"reason":"not_supported"`)
	c.do("POST", "host/state", `{"host_id":"`+host+`","phase":"active","turn_id":"t1","control":{"on":false,"reason":"unknown_mode"}}`)
	expect("watch-only stop", "POST", "console/stop", `{"turn_id":"t1"}`, 409, `"reason":"unknown_mode"`)
	expect("watch-only end", "POST", "console/end", "{}", 200, `"seq":1`)
	c.do("POST", "host/state", `{"host_id":"`+host+`","phase":"active","turn_id":"t1","control":{"on":true}}`)
	expect("stop of another turn", "POST", "console/stop", `{"turn_id":"t0"}`, 200, `"seq":null`)
	expect("stop without a turn", "POST", "console/stop", `{}`, 422)
	expect("stop", "POST", "console/stop", `{"turn_id":"t1"}`, 200, `"seq":2`)
	c.do("POST", "host/permissions", `{"host_id":"`+host+`","request_id":"r1","open":{"tool":"Bash","summary":"ls"}}`)
	expect("unknown request", "POST", "console/permissions/r9", `{"decision":"allow"}`, 404, `"code":"no_permission"`)
	expect("another decision", "POST", "console/permissions/r1", `{"decision":"always"}`, 422)
	expect("allow", "POST", "console/permissions/r1", `{"decision":"allow"}`, 200, `"state":"pending"`, `"seq":3`)
	expect("an after never answered", "GET", "host/commands?host_id="+host+"&after=3&wait=0", "", 400, `"code":"invalid_cursor"`)
	expect("first poll", "GET", "host/commands?host_id="+host+"&wait=0", "", 200, `"cursor":3`, `"seq":1`, `"seq":2`, `"kind":"decision"`)
	expect("passing the cursor", "GET", "host/commands?host_id="+host+"&after=3&wait=0", "", 200, `"cursor":3`, `"commands":[]`)
	expect("stop again", "POST", "console/stop", `{"turn_id":"t1"}`, 200, `"seq":4`)
	m.Advance(offlineAfter)
	expect("offline", "POST", "console/stop", `{"turn_id":"t1"}`, 409, `"code":"host_offline"`, `"machine":"mbp"`)
	if got := commandStates(m); got != "delivered delivered delivered expired" {
		t.Fatalf("commands %s", got)
	}
	next := mintULID(t, m.now)
	c.do("POST", "host/register", `{"host_id":"`+next+`","machine":"mini"}`)
	expect("the old host", "GET", "host/commands?host_id="+host+"&wait=0", "", 409, `"code":"host_superseded"`)
	expect("a new host", "GET", "host/commands?host_id="+next+"&wait=0", "", 200, `"cursor":3`, `"commands":[]`)
}

// expect makes one call and checks its status, and that its answer holds
// each of has.
func (c pageClient) expect(what, method, path, body string, status int, has ...string) {
	c.t.Helper()
	got, answer := c.do(method, path, body)
	for _, s := range has {
		if !strings.Contains(answer, s) {
			got = -got
		}
	}
	if got != status {
		c.t.Fatalf("%s: %d %s, want %d with %q", what, got, answer, status, has)
	}
}

// commandStates are the states of the test session's commands, in seq
// order.
func commandStates(m *Model) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for _, c := range m.sessions[modelSessionID].commands {
		out = append(out, c.state)
	}
	return strings.Join(out, " ")
}

// A full control log refuses only a write that queues a command: Stop of a
// turn that isn't running, an unknown request and one no longer pending
// answer as they would with room.
func TestModelPageWritesAtTheCap(t *testing.T) {
	t.Parallel()
	m, url := NewModel(t, "owner-token")
	m.OpenSession(modelSessionID, Owner)
	c := pageClient{t, url}
	host := mintULID(t, m.now)
	c.do("POST", "host/register", `{"host_id":"`+host+`","machine":"mbp","control":{"on":true}}`)
	c.do("POST", "host/state", `{"host_id":"`+host+`","phase":"active","turn_id":"t1"}`)
	c.do("POST", "host/permissions", `{"host_id":"`+host+`","request_id":"r1","open":{"tool":"Bash","summary":"ls"}}`)
	c.do("POST", "host/permissions", `{"host_id":"`+host+`","request_id":"r1","resolve":{"decision":"allow","via":"terminal"}}`)
	m.SetLimits(ModelLimits{PendingPermissions: 256, ControlEvents: int64(len(m.Log(modelSessionID))), ControlBytes: 1 << 20})
	c.expect("stop of another turn", "POST", "console/stop", `{"turn_id":"t0"}`, 200, `"seq":null`)
	c.expect("unknown request", "POST", "console/permissions/r9", `{"decision":"deny"}`, 404, `"code":"no_permission"`)
	c.expect("answered request", "POST", "console/permissions/r1", `{"decision":"deny"}`, 200, `"state":"allowed"`, `"seq":null`)
	c.expect("stop", "POST", "console/stop", `{"turn_id":"t1"}`, 413, `"code":"control_log_full"`)
	c.expect("end", "POST", "console/end", "", 413, `"code":"control_log_full"`)
}

// As entire-api (huma v2.27.0 validates the path, query and body before
// the handler): a malformed write or poll is refused before the session is
// looked up, 400 for a body that is empty or not JSON, 422 for one that
// breaks the schema; End takes no body.
func TestModelChecksTheInputBeforeTheSession(t *testing.T) {
	t.Parallel()
	m, url := NewModel(t, "owner-token")
	c := pageClient{t, url}
	c.expect("stop without a turn", "POST", "console/stop", `{}`, 422)
	c.expect("stop without a body", "POST", "console/stop", ``, 400)
	c.expect("another decision", "POST", "console/permissions/r1", `{"decision":"always"}`, 422)
	c.expect("a decision not JSON", "POST", "console/permissions/r1", `allow`, 400)
	c.expect("a poll without a host", "GET", "host/commands?wait=0", "", 422)
	c.expect("a well-formed stop", "POST", "console/stop", `{"turn_id":"t1"}`, 404, `"code":"no_live_session"`)
	m.OpenSession(modelSessionID, Owner)
	c.expect("end with a body", "POST", "console/end", `not json`, 409, `"code":"host_offline"`)
}

// As huma reads a query and a path: an empty value is an absent one (wait=
// is the default 20, after= no after); request_id's 256 are characters.
func TestModelReadsTheInputAsHuma(t *testing.T) {
	t.Parallel()
	m, url := NewModel(t, "owner-token")
	m.OpenSession(modelSessionID, Owner)
	c := pageClient{t, url}
	host := mintULID(t, m.now)
	c.do("POST", "host/register", `{"host_id":"`+host+`","machine":"mbp","control":{"on":true}}`)
	c.expect("end", "POST", "console/end", "", 200, `"seq":1`)
	c.expect("empty after and wait", "GET", "host/commands?host_id="+host+"&after=&wait=", "", 200, `"cursor":1`, `"kind":"end"`)
	long := strings.Repeat("é", maxRequestIDRunes)
	c.expect("256 characters", "POST", "console/permissions/"+long, `{"decision":"allow"}`, 404, `"code":"no_permission"`)
	c.expect("257 characters", "POST", "console/permissions/"+long+"é", `{"decision":"allow"}`, 422)
}

// As entire-api's poll: each pass first expires the waiting decisions never
// sent to the host whose request is no longer pending (never listed), then
// passing the cursor delivers what is still waiting through it: a decision
// the host was sent, though its request was answered meanwhile, is
// delivered.
func TestModelPassingTheCursorDeliversASentDecision(t *testing.T) {
	t.Parallel()
	m, url := NewModel(t, "owner-token")
	m.OpenSession(modelSessionID, Owner)
	c := pageClient{t, url}
	host := mintULID(t, m.now)
	c.do("POST", "host/register", `{"host_id":"`+host+`","machine":"mbp","control":{"on":true}}`)
	c.do("POST", "host/state", `{"host_id":"`+host+`","phase":"active","turn_id":"t1"}`)
	for _, r := range []string{"r1", "r2"} {
		c.do("POST", "host/permissions", `{"host_id":"`+host+`","request_id":"`+r+`","open":{"tool":"Bash","summary":"ls"}}`)
	}
	c.expect("allow r1", "POST", "console/permissions/r1", `{"decision":"allow"}`, 200, `"seq":1`)
	c.expect("first poll", "GET", "host/commands?host_id="+host+"&wait=0", "", 200, `"cursor":1`)
	c.expect("allow r2", "POST", "console/permissions/r2", `{"decision":"allow"}`, 200, `"seq":2`)
	for _, r := range []string{"r1", "r2"} {
		c.do("POST", "host/permissions", `{"host_id":"`+host+`","request_id":"`+r+`","resolve":{"decision":"allow","via":"terminal"}}`)
	}
	c.expect("stop", "POST", "console/stop", `{"turn_id":"t1"}`, 200, `"seq":3`)
	c.expect("next poll", "GET", "host/commands?host_id="+host+"&after=1&wait=0", "", 200, `"cursor":3`, `"seq":3`)
	c.expect("passing the cursor", "GET", "host/commands?host_id="+host+"&after=3&wait=0", "", 200, `"cursor":3`, `"commands":[]`)
	if got := commandStates(m); got != "delivered expired delivered" {
		t.Fatalf("commands %s", got)
	}
}

// Elsewhere's counted answers are the host's POSTs': a poll running beside
// them never takes their turn. Every call (n < 0) includes the poll.
func TestModelElsewhereLeavesThePollItsOwn(t *testing.T) {
	t.Parallel()
	m, url := NewModel(t, "owner-token")
	m.OpenSession(modelSessionID, Owner)
	c := pageClient{t, url}
	host := mintULID(t, m.now)
	c.do("POST", "host/register", `{"host_id":"`+host+`","machine":"mbp"}`)
	m.Elsewhere(1)
	c.expect("the poll", "GET", "host/commands?host_id="+host+"&wait=0", "", 200)
	c.expect("the heartbeat", "POST", "host/heartbeat", `{"host_id":"`+host+`"}`, 404, "not in this region")
	m.Elsewhere(-1)
	c.expect("the poll, everywhere", "GET", "host/commands?host_id="+host+"&wait=0", "", 404, "not in this region")
	c.expect("the poll, again", "GET", "host/commands?host_id="+host+"&wait=0", "", 404, "not in this region")
}

// Every pass of a poll admits its host, as entire-api's (settle, then a
// sign of life): a page write that settles the silent host offline wakes
// the parked poll, whose next pass brings it back.
func TestModelPollPassesAdmitTheHost(t *testing.T) {
	t.Parallel()
	m, url := NewModel(t, "owner-token")
	m.OpenSession(modelSessionID, Owner)
	c := pageClient{t, url}
	host := mintULID(t, m.now)
	c.do("POST", "host/register", `{"host_id":"`+host+`","machine":"mbp","control":{"on":true}}`)
	got := make(chan string, 1)
	go func() {
		_, body, err := c.send("GET", "host/commands?host_id="+host+"&wait=20", "")
		if err != nil {
			body = err.Error()
		}
		got <- body
	}()
	WaitFor(t, "the poll to park", func() bool { return m.Parked(modelSessionID) == 1 })
	m.Advance(offlineAfter)
	c.expect("settled offline", "POST", "console/end", "", 409, `"code":"host_offline"`)
	WaitFor(t, "the poll to bring the host back", func() bool { _, _, online := m.Host(modelSessionID); return online })
	c.expect("end", "POST", "console/end", "", 200, `"seq":1`)
	select {
	case body := <-got:
		if !strings.Contains(body, `"kind":"end"`) {
			t.Fatalf("poll: %s", body)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the parked poll didn't wake")
	}
	if kinds := logKinds(m); !strings.Contains(kinds, "host.offline host.online") {
		t.Fatalf("log %s", kinds)
	}
}

func logKinds(m *Model) string {
	var out []string
	for _, e := range m.Log(modelSessionID) {
		out = append(out, e.Kind)
	}
	return strings.Join(out, " ")
}

// A poll that ends early answers what its last pass had, as entire-api's:
// its request ended (a 200 recorded, not a 503), or its wait ran out (no
// pass after it: the clock past 45 s settles nothing).
func TestModelPollEndsWithItsLastPass(t *testing.T) {
	t.Parallel()
	m, url := NewModel(t, "owner-token")
	m.OpenSession(modelSessionID, Owner)
	c := pageClient{t, url}
	host := mintULID(t, m.now)
	c.do("POST", "host/register", `{"host_id":"`+host+`","machine":"mbp","control":{"on":true}}`)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+"/api/v0/repos/"+repoID+"/stream/sessions/"+modelSessionID+"/host/commands?host_id="+host+"&wait=20", nil)
		if err != nil {
			return
		}
		req.Header.Set("Authorization", "Bearer owner-token")
		if res, err := http.DefaultClient.Do(req); err == nil {
			_ = res.Body.Close()
		}
	}()
	WaitFor(t, "the poll to park", func() bool { return m.Parked(modelSessionID) == 1 })
	cancel()
	<-done
	WaitFor(t, "the poll's answer", func() bool { return m.Parked(modelSessionID) == 0 && len(m.Calls()) == 2 })
	if call := m.Calls()[1]; call.Route != "commands" || call.Status != http.StatusOK {
		t.Fatalf("ended poll: %s %d", call.Route, call.Status)
	}
	out := make(chan string, 1)
	go func() {
		// wait=2: a real wait, and the margin for the test to see it parked.
		_, body, err := c.send("GET", "host/commands?host_id="+host+"&wait=2", "")
		if err != nil {
			body = err.Error()
		}
		out <- body
	}()
	WaitFor(t, "the poll to park", func() bool { return m.Parked(modelSessionID) == 1 })
	m.Advance(offlineAfter)
	if body := <-out; !strings.Contains(body, `"commands":[]`) {
		t.Fatalf("poll: %s", body)
	}
	if kinds := logKinds(m); strings.Contains(kinds, "host.offline") {
		t.Fatalf("a pass after the wait: %s", kinds)
	}
}

// Room in the control log is entire-api's: the queued command's body as
// stored, plus 32 bytes; created_at is written in milliseconds.
func TestModelSizesAQueuedCommand(t *testing.T) {
	t.Parallel()
	m, url := NewModel(t, "owner-token")
	m.OpenSession(modelSessionID, Owner)
	c := pageClient{t, url}
	host := mintULID(t, m.now)
	c.do("POST", "host/register", `{"host_id":"`+host+`","machine":"mbp","control":{"on":true}}`)
	id := strings.Repeat("r", 200)
	c.do("POST", "host/permissions", `{"host_id":"`+host+`","request_id":"`+id+`","open":{"tool":"Bash","summary":"ls"}}`)
	room := func(n int) {
		m.mu.Lock()
		used := m.sessions[modelSessionID].logBytes
		m.mu.Unlock()
		m.SetLimits(ModelLimits{PendingPermissions: 256, ControlEvents: 1000, ControlBytes: used + int64(n)})
	}
	room(len(`{}`) + 31)
	c.expect("end past the cap", "POST", "console/end", "", 413, `"code":"control_log_full"`)
	room(len(`{}`) + 32)
	c.expect("end at the cap", "POST", "console/end", "", 200, `"seq":1`)
	decision := len(`{"decision":"allow","request_id":"` + id + `"}`)
	room(decision + 31)
	c.expect("decision past the cap", "POST", "console/permissions/"+id, `{"decision":"allow"}`, 413, `"code":"control_log_full"`)
	room(decision + 32)
	c.expect("decision at the cap", "POST", "console/permissions/"+id, `{"decision":"allow"}`, 200, `"seq":2`)
	c.expect("created_at", "GET", "host/commands?host_id="+host+"&wait=0", "", 200, `"created_at":"2026-12-04T10:00:00.000Z"`)
}
