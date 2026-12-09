//nolint:goconst // the tests' literal inputs and outputs, as written
package streamtest

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

const modelSessionID = "3f2c9a10-5b7e-4c1d-9e8f-0a1b2c3d4e5f"

// modelClient posts to a model's host routes as its owner.
type modelClient struct {
	t    *testing.T
	m    *Model
	url  string
	host string // the host id the posts carry
}

// newModelClient is a model with the session open and a host registered.
func newModelClient(t *testing.T) *modelClient {
	t.Helper()
	m, url := NewModel(t, "owner-token")
	m.OpenSession(modelSessionID, Owner)
	c := &modelClient{t: t, m: m, url: url, host: mintULID(t, m.now)}
	if got, _ := c.post("register", `"machine":"m"`); got != http.StatusOK {
		t.Fatalf("register %d", got)
	}
	return c
}

// post sends {"host_id": <host>, <fields>} to route and returns the
// status and the answer's code.
func (c *modelClient) post(route, fields string) (int, string) {
	c.t.Helper()
	body := `{"host_id":"` + c.host + `",` + fields + `}`
	req, err := http.NewRequestWithContext(c.t.Context(), http.MethodPost,
		c.url+"/api/v0/repos/"+RepoGroupID+"/stream/sessions/"+modelSessionID+"/host/"+route, bytes.NewReader([]byte(body)))
	if err != nil {
		c.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer owner-token")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer res.Body.Close()
	var answer struct {
		Code string `json:"code"`
	}
	data, _ := io.ReadAll(res.Body)   //nolint:errcheck // decoded below
	_ = json.Unmarshal(data, &answer) //nolint:errcheck // a 204 has none
	return res.StatusCode, answer.Code
}

func (c *modelClient) kinds() []string {
	var out []string
	for _, e := range c.m.Log(modelSessionID) {
		out = append(out, e.Kind)
	}
	return out
}

// A post refused on its body (400 invalid_body, 400 invalid_event, 422)
// is no sign of life: it doesn't bring an offline host back. One refused
// after its host was admitted (404 no_permission, a key reused for another
// event) is, as entire-api keeps what its transaction wrote before the
// refusal.
func TestModelRefusedPostsAndTheHostsLife(t *testing.T) {
	t.Parallel()
	c := newModelClient(t)
	for _, tc := range []struct {
		route, fields string
		want          int
	}{
		{routeState, `"phase":"idle","last_error":{"kind":"nope"}`, http.StatusBadRequest},
		{routeState, `"phase":"bogus"`, http.StatusUnprocessableEntity},
		{"events", `"events":[{"key":"e1","kind":"session.cleared","body":{}}]`, http.StatusBadRequest},
		{"permissions", `"request_id":"p1"`, http.StatusUnprocessableEntity},
		{"permissions", `"request_id":"p 1","open":{"tool":"Bash","summary":"ls"}`, http.StatusBadRequest},
		{"permissions/p1/resolve", `"decision":"allow"`, http.StatusBadRequest},
	} {
		c.m.Advance(offlineAfter + time.Second)
		if got, _ := c.post(tc.route, tc.fields); got != tc.want {
			t.Fatalf("%s %s: status %d, want %d", tc.route, tc.fields, got, tc.want)
		}
		if _, _, online := c.m.Host(modelSessionID); online || countKind(c.kinds(), "host.online") > 1 {
			t.Fatalf("%s: a post refused on its body revived the host: %v", tc.route, c.kinds())
		}
	}
	if got, _ := c.post("events", `"events":[{"key":"a","kind":"terminal.attached","body":{}}]`); got != http.StatusOK {
		t.Fatalf("events %d", got)
	}
	for _, tc := range []struct{ route, fields, code string }{
		{"permissions/nope/resolve", `"decision":"allow","via":"terminal"`, "no_permission"},
		{"events", `"events":[{"key":"a","kind":"terminal.detached","body":{}}]`, "invalid_event"},
	} {
		c.m.Advance(offlineAfter + time.Second)
		if _, code := c.post(tc.route, tc.fields); code != tc.code {
			t.Fatalf("%s: code %q, want %q", tc.route, code, tc.code)
		}
		if _, _, online := c.m.Host(modelSessionID); !online {
			t.Fatalf("%s: the admitted host is still offline: %v", tc.route, c.kinds())
		}
		if k := c.kinds(); k[len(k)-1] != "host.online" {
			t.Fatalf("%s: log %v: want host.online last", tc.route, k)
		}
	}
}

// A session takes 256 pending requests (here 2): a new one beyond is 409
// too_many_permissions with nothing stored; one that exists still answers
// its state, and an answered one frees a place.
func TestModelTooManyPermissions(t *testing.T) {
	t.Parallel()
	c := newModelClient(t)
	c.m.SetLimits(ModelLimits{PendingPermissions: 2, ControlEvents: 100, ControlBytes: 1 << 20})
	open := func(id string) (int, string) {
		return c.post("permissions", `"request_id":"`+id+`","open":{"tool":"Bash","summary":"ls"}`)
	}
	for _, id := range []string{"r1", "r2"} {
		if got, _ := open(id); got != http.StatusOK {
			t.Fatalf("open %s: %d", id, got)
		}
	}
	before := len(c.kinds())
	if got, code := open("r3"); got != http.StatusConflict || code != "too_many_permissions" {
		t.Fatalf("open r3: %d %s", got, code)
	}
	if len(c.kinds()) != before {
		t.Fatalf("a refused open wrote %v", c.kinds()[before:])
	}
	if got, _ := open("r1"); got != http.StatusOK {
		t.Fatalf("reopening r1: %d", got)
	}
	if got, _ := c.post("permissions/r1/resolve", `"decision":"deny","via":"terminal"`); got != http.StatusOK {
		t.Fatalf("resolve: %d", got)
	}
	if got, _ := open("r3"); got != http.StatusOK {
		t.Fatalf("open r3 after an answer: %d", got)
	}
}

// The control log's caps refuse the host's writes whole (413
// control_log_full), events or a permission's open; a batch of retries
// alone still answers its ids, and the server's own events (a resolve's,
// presence) go past them.
func TestModelControlLogFull(t *testing.T) {
	t.Parallel()
	c := newModelClient(t) // host.online: 1 event
	c.m.SetLimits(ModelLimits{PendingPermissions: 256, ControlEvents: 4, ControlBytes: 1 << 20})
	if got, _ := c.post("permissions", `"request_id":"r1","open":{"tool":"Bash","summary":"ls"}`); got != http.StatusOK {
		t.Fatalf("open: %d", got)
	}
	if got, _ := c.post("events", `"events":[{"key":"a","kind":"terminal.attached","body":{}}]`); got != http.StatusOK {
		t.Fatalf("events: %d", got)
	}
	// 3 of 4: two new events don't fit, nor does the batch in part
	got, code := c.post("events", `"events":[{"key":"a","kind":"terminal.attached","body":{}},{"key":"b","kind":"terminal.detached","body":{}},{"key":"c","kind":"terminal.attached","body":{}}]`)
	if got != http.StatusRequestEntityTooLarge || code != "control_log_full" || len(c.kinds()) != 3 {
		t.Fatalf("over the cap: %d %s, log %v", got, code, c.kinds())
	}
	if got, _ := c.post("events", `"events":[{"key":"b","kind":"terminal.detached","body":{}}]`); got != http.StatusOK {
		t.Fatalf("the last place: %d", got)
	}
	if got, _ := c.post("events", `"events":[{"key":"a","kind":"terminal.attached","body":{}},{"key":"b","kind":"terminal.detached","body":{}}]`); got != http.StatusOK {
		t.Fatalf("retries at the cap: %d", got)
	}
	if got, code := c.post("permissions", `"request_id":"r2","open":{"tool":"Bash","summary":"ls"}`); got != http.StatusRequestEntityTooLarge || code != "control_log_full" {
		t.Fatalf("open at the cap: %d %s", got, code)
	}
	if got, _ := c.post("permissions/r1/resolve", `"expired":"turn_end"`); got != http.StatusOK {
		t.Fatalf("resolve at the cap: %d", got)
	}
	c.m.Advance(offlineAfter + time.Second)
	if got, _ := c.post(routeHeartbeat, `"x":1`); got != http.StatusNoContent {
		t.Fatalf("heartbeat at the cap: %d", got)
	}
	if k := c.kinds(); !slices.Equal(k[4:], []string{"permission.expired", "host.offline", "host.online"}) {
		t.Fatalf("the server's own events past the cap: %v", k)
	}
	var size int64
	for _, e := range c.m.Log(modelSessionID) {
		size += int64(len(e.Body))
	}
	c.m.SetLimits(ModelLimits{PendingPermissions: 256, ControlEvents: 100, ControlBytes: size + int64(len(`{"turn_id":"t1"}`)) - 1})
	got, code = c.post("events", `"events":[{"key":"s","kind":"turn.start","body":{"turn_id":"t1","prompt":"dropped"}}]`)
	if got != http.StatusRequestEntityTooLarge || code != "control_log_full" {
		t.Fatalf("a body (as stored) one byte over the bytes cap: %d %s", got, code)
	}
}

// The list (A.8): an open session with a transcript event within the hour
// is listed to whoever may see it, its console marker to its owner only;
// past the hour only its owner sees it, and only while its host is online.
func TestModelListsOnlineConsoleHostsToTheOwnerOnly(t *testing.T) {
	t.Parallel()
	c := newModelClient(t)
	c.m.SetToken("teammate-token", Teammate)
	c.m.SetToken("no-push-token", NoPush)
	list := func(token string) string {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, c.url+"/api/v0/repos/"+repoID+"/stream/sessions", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var out struct {
			Sessions []struct {
				SessionID string          `json:"sessionId"`
				Console   json.RawMessage `json:"console"`
			} `json:"sessions"`
		}
		if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
			t.Fatal(err)
		}
		var rows []string
		for _, r := range out.Sessions {
			rows = append(rows, strings.TrimSpace(r.SessionID+" "+string(r.Console)))
		}
		return strings.Join(rows, "; ")
	}
	if got, want := list("owner-token"), modelSessionID+` {"hostOnline":true,"machine":"m","pendingPermissions":0,"phase":"idle"}`; got != want {
		t.Fatalf("owner: %s, want %s", got, want)
	}
	if got := list("teammate-token"); got != modelSessionID {
		t.Fatalf("teammate: %s", got)
	}
	if got := list("no-push-token"); got != "" {
		t.Fatalf("no push: %s", got)
	}
	for range 5 { // past the hour, the host still posting
		c.m.Advance(15 * time.Minute)
		if got, _ := c.post(routeHeartbeat, `"x":1`); got != http.StatusNoContent {
			t.Fatalf("heartbeat %d", got)
		}
	}
	if got := list("owner-token"); !strings.HasPrefix(got, modelSessionID+` {"hostOnline":true`) {
		t.Fatalf("owner past the hour, host online: %s", got)
	}
	if got := list("teammate-token"); got != "" {
		t.Fatalf("teammate past the hour: %s", got)
	}
	c.m.Advance(offlineAfter)
	if got := list("owner-token"); got != "" {
		t.Fatalf("owner past the hour, host offline: %s", got)
	}
}

func countKind(kinds []string, k string) int {
	n := 0
	for _, x := range kinds {
		if x == k {
			n++
		}
	}
	return n
}

// The console's routes take the repo's repo_ group id only: a placement
// ULID (what `entire repo view` names, and the ingest takes) is refused
// with 400 repo_group_id_required before the caller is checked, and a
// repo_ id of another group meets the push gate's 403. The repo's
// metadata names the group, by either id, on entire-api's v1 only (its
// repoMeta): on v0, with the stream's routes, it is a 404.
func TestModelAddressesTheConsoleByTheRepoGroup(t *testing.T) {
	t.Parallel()
	m, url := NewModel(t, "owner-token")
	m.OpenSession(modelSessionID, Owner)
	send := func(method, path, token string) (int, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, url+path, strings.NewReader(`{"host_id":"`+mintULID(t, m.now)+`","machine":"m"}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, _ := io.ReadAll(res.Body) //nolint:errcheck // compared below
		return res.StatusCode, data
	}
	register := "/stream/sessions/" + modelSessionID + "/host/register"
	for _, tc := range []struct {
		repo, token string
		status      int
		code        string
	}{
		{repoID, "owner-token", http.StatusBadRequest, "repo_group_id_required"},
		{repoID, "nobody", http.StatusBadRequest, "repo_group_id_required"},
		{repoGroupULID, "owner-token", http.StatusBadRequest, "repo_group_id_required"},
		{"repo_01M5CMNQ3J4T730J7VG190KXXX", "owner-token", http.StatusForbidden, "forbidden"},
		{RepoGroupID, "owner-token", http.StatusOK, ""},
	} {
		status, data := send(http.MethodPost, "/api/v0/repos/"+tc.repo+register, tc.token)
		var p struct {
			Code string `json:"code"`
		}
		_ = json.Unmarshal(data, &p) //nolint:errcheck // a 200 has none
		if status != tc.status || p.Code != tc.code {
			t.Fatalf("%s as %s: %d %s, want %d %s", tc.repo, tc.token, status, data, tc.status, tc.code)
		}
	}
	if n := len(m.Log(modelSessionID)); n != 1 {
		t.Fatalf("log %d events, want the one registration's", n)
	}
	for _, repo := range []string{repoID, RepoGroupID} {
		if status, data := send(http.MethodGet, "/api/v0/repos/"+repo, "owner-token"); status != http.StatusNotFound {
			t.Fatalf("metadata on v0 by %s: %d %s, want a 404", repo, status, data)
		}
		status, data := send(http.MethodGet, "/api/v1/repos/"+repo, "owner-token")
		var meta struct {
			ID    string `json:"id"`
			Group string `json:"repo_group_id"`
		}
		if err := json.Unmarshal(data, &meta); err != nil || status != http.StatusOK || meta.ID != repo || meta.Group != repoGroupULID {
			t.Fatalf("metadata by %s: %d %s", repo, status, data)
		}
	}
}
