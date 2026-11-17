package livestream_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/entireio/entire-stream/internal/livestream"
)

const (
	listPath   = "/api/v0/repos/" + testRepo + "/stream/sessions"
	staleToken = "stale"
	badToken   = "bad"
)

// compactError is entire-api's error body.
type compactError struct {
	Error string `json:"error"`
}

// writeString writes s as (part of) an answer; a failed write is the
// client gone.
func writeString(w io.Writer, s string) {
	if _, err := io.WriteString(w, s); err != nil {
		return
	}
}

// apiModel models entire-api's live-session reads: the overlaps route and
// the list route with its touching filter, behind a bearer token.
type apiModel struct {
	mu     sync.Mutex
	token  string            // accepted token
	repo   string            // accepted repo; another gets 409 wrong_cell
	answer map[string]string // body by path
	// badTouching is a touching value the list refuses, as the server
	// refuses an invalid path.
	badTouching string
	requests    []*http.Request
}

func (m *apiModel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests = append(m.requests, r)
	switch {
	case r.Method != http.MethodGet:
		w.WriteHeader(http.StatusMethodNotAllowed)
	case r.Header.Get("Authorization") != "Bearer "+m.token:
		w.WriteHeader(http.StatusUnauthorized)
	case r.PathValue("repo") != m.repo:
		refuse(w, http.StatusConflict, "wrong_cell", nil)
	case m.badTouching != "" && slices.Contains(r.URL.Query()["touching"], m.badTouching):
		writeJSON(w, http.StatusBadRequest, compactError{fmt.Sprintf("touching %q is not a clean repo-relative path", m.badTouching)})
	default:
		body, ok := m.answer[r.URL.Path]
		if !ok {
			writeJSON(w, http.StatusNotFound, compactError{"no live session with that id"})
			return
		}
		writeJSON(w, http.StatusOK, json.RawMessage(body))
	}
}

// touchingAsked is the touching values of the n-th request.
func (m *apiModel) touchingAsked(n int) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.requests[n].URL.Query()["touching"]
}

func newAPIModel(t *testing.T, answer map[string]string) (*apiModel, *fakeCreds, *livestream.Client) {
	t.Helper()
	m := &apiModel{token: goodToken, repo: testRepo, answer: answer}
	mux := http.NewServeMux()
	mux.Handle("GET /api/v0/repos/{repo}/", m)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	creds := &fakeCreds{token: goodToken, apiURL: srv.URL, repoID: testRepo}
	c := livestream.NewClient(livestream.Config{Credentials: creds})
	t.Cleanup(c.Close)
	return m, creds, c
}

func TestOverlapsAreRead(t *testing.T) {
	t.Parallel()
	_, _, c := newAPIModel(t, map[string]string{
		"/api/v0/repos/repo-1/stream/sessions/s:agent:a1/overlaps": `{"$schema":"https://api.example/schemas/LiveSessionOverlaps.json","overlaps":[{"path":"src/a.go","sessionId":"o1:agent:x","familyRoot":"o1","owner":{"id":"u2","login":"bob"},"lastEditAt":"2026-11-09T10:00:00.000Z","own":false,"extra":1}]}`,
	})
	got, err := c.Overlaps(t.Context(), "s:agent:a1")
	if err != nil {
		t.Fatal(err)
	}
	want := []livestream.Overlap{{Path: "src/a.go", SessionID: "o1:agent:x", FamilyRoot: "o1", Owner: livestream.Owner{ID: "u2", Login: "bob"}, LastEditAt: time.Date(2026, 11, 9, 10, 0, 0, 0, time.UTC)}}
	if len(got) != 1 || got[0] != want[0] {
		t.Fatalf("Overlaps = %+v, want %+v", got, want)
	}
}

func TestLiveSessionsAskTouchingPaths(t *testing.T) {
	t.Parallel()
	m, _, c := newAPIModel(t, map[string]string{
		listPath: `{"sessions":[{"sessionId":"s1","agent":"Claude Code","owner":{"login":"bob","identity":{}},"lastEventAt":"2026-11-09T10:00:00.000Z","touching":["a b.go"]}]}`,
	})
	const spaced = "a b.go"
	const accented = "é/x#1+%.go"
	got, err := c.LiveSessions(t.Context(), []string{spaced, "c&d.go", accented})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].SessionID != "s1" || *got[0].Owner.Login != "bob" || !slices.Equal(got[0].Touching, []string{spaced}) || len(got[0].Raw) == 0 {
		t.Fatalf("LiveSessions = %+v", got)
	}
	if q := m.touchingAsked(0); !slices.Equal(q, []string{spaced, "c&d.go", accented}) {
		t.Fatalf("touching sent as %q", q)
	}
	if _, err := c.LiveSessions(t.Context(), make([]string, livestream.MaxTouching+1)); err == nil {
		t.Fatal("too many paths were asked")
	}
}

// A server without the touching filter (entire-api before it) lists every
// live session, none with what it touched: that is refused, never shown as
// sessions touching the paths. Without touching asked, the same answer is
// read.
func TestLiveSessionsRefuseAnUnfilteredAnswer(t *testing.T) {
	t.Parallel()
	_, _, c := newAPIModel(t, map[string]string{
		listPath: `{"sessions":[{"sessionId":"s1","agent":"Claude Code","owner":{"login":"bob","identity":{}},"lastEventAt":"2026-11-09T10:00:00.000Z"}]}`,
	})
	if got, err := c.LiveSessions(t.Context(), []string{"notes.md"}); !errors.Is(err, livestream.ErrTouchingUnsupported) {
		t.Fatalf("LiveSessions = %+v, %v; want ErrTouchingUnsupported", got, err)
	}
	if got, err := c.LiveSessions(t.Context(), nil); err != nil || len(got) != 1 {
		t.Fatalf("LiveSessions without touching = %+v, %v", got, err)
	}
}

func TestReadsRefreshOnceAfter401AndWrongCell(t *testing.T) {
	t.Parallel()
	answer := map[string]string{listPath: `{"sessions":[]}`}
	_, creds, c := newAPIModel(t, answer)
	creds.token, creds.afterRefresh = staleToken, goodToken
	creds.repoID, creds.freshRepoID = "old-repo", testRepo
	if _, err := c.LiveSessions(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if token, target := creds.refreshes(); token != 1 || target != 1 {
		t.Fatalf("refreshed the token %d and the target %d times, want once each", token, target)
	}
	// Still refused after a refresh: the login is refused, and the
	// client's streams go on (nothing else stops).
	creds.token, creds.afterRefresh = badToken, badToken
	if _, err := c.LiveSessions(t.Context(), nil); !errors.Is(err, livestream.ErrUnauthorized) {
		t.Fatalf("err = %v, want ErrUnauthorized", err)
	}
	if c.Fatal() != nil {
		t.Fatal("a refused read stopped the client")
	}
}

func TestReadsNeverFollowARedirect(t *testing.T) {
	t.Parallel()
	var hit atomic.Bool
	elsewhere := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hit.Store(true) }))
	t.Cleanup(elsewhere.Close)
	srv := httptest.NewServer(http.RedirectHandler(elsewhere.URL, http.StatusTemporaryRedirect))
	t.Cleanup(srv.Close)
	c := livestream.NewClient(livestream.Config{Credentials: &fakeCreds{token: goodToken, apiURL: srv.URL, repoID: testRepo}})
	t.Cleanup(c.Close)
	_, err := c.Overlaps(t.Context(), "s1")
	var se *livestream.ReadError
	if !errors.As(err, &se) || se.StatusCode != http.StatusTemporaryRedirect || hit.Load() {
		t.Fatalf("err = %v (redirect followed: %v), want the 307 as a refusal", err, hit.Load())
	}
}

func TestOverlapsOfAnUnknownSessionAreAnError(t *testing.T) {
	t.Parallel()
	_, _, c := newAPIModel(t, nil)
	_, err := c.Overlaps(t.Context(), "nope")
	var se *livestream.ReadError
	if !errors.As(err, &se) || se.StatusCode != http.StatusNotFound || se.Code != "" || se.Message != "no live session with that id" || !se.JSONError {
		t.Fatalf("err = %+v, want the 404 with the server's JSON error", se)
	}
}

// An entire-api without the overlaps route answers from its router (chi's
// plain-text 404) or, behind the gateway, a problem+json page: neither is
// its JSON error.
func TestARouteMissingIsNotAJSONError(t *testing.T) {
	t.Parallel()
	for name, h := range map[string]http.HandlerFunc{
		"router": http.NotFound,
		"gateway": func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(http.StatusNotFound)
			writeString(w, `{"title":"Not Found","status":404,"detail":"not found"}`)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(h)
			t.Cleanup(srv.Close)
			c := livestream.NewClient(livestream.Config{Credentials: &fakeCreds{token: goodToken, apiURL: srv.URL, repoID: testRepo}})
			t.Cleanup(c.Close)
			_, err := c.Overlaps(t.Context(), "s1")
			var se *livestream.ReadError
			if !errors.As(err, &se) || se.StatusCode != http.StatusNotFound || se.JSONError {
				t.Fatalf("err = %+v, want a 404 that is not a JSON error", se)
			}
		})
	}
}

func TestOverlapsRefreshTheTokenOnce(t *testing.T) {
	t.Parallel()
	_, creds, c := newAPIModel(t, map[string]string{
		"/api/v0/repos/repo-1/stream/sessions/s1/overlaps": `{"overlaps":[]}`,
	})
	creds.token, creds.afterRefresh = staleToken, goodToken
	if got, err := c.Overlaps(t.Context(), "s1"); err != nil || len(got) != 0 {
		t.Fatalf("Overlaps = %v, %v", got, err)
	}
	creds.token, creds.afterRefresh = badToken, badToken
	if _, err := c.Overlaps(t.Context(), "s1"); !errors.Is(err, livestream.ErrUnauthorized) {
		t.Fatalf("err = %v, want ErrUnauthorized", err)
	}
	if token, target := creds.refreshes(); token != 2 || target != 0 {
		t.Fatalf("refreshed the token %d and the target %d times, want once per read", token, target)
	}
	if c.Fatal() != nil {
		t.Fatal("a refused read stopped the client")
	}
}

func TestARefusedTouchingPathIsAReadError(t *testing.T) {
	t.Parallel()
	m, _, c := newAPIModel(t, map[string]string{listPath: `{"sessions":[]}`})
	m.badTouching = "a/../b.go"
	_, err := c.LiveSessions(t.Context(), []string{"ok.go", "a/../b.go"})
	var se *livestream.ReadError
	if !errors.As(err, &se) || se.StatusCode != http.StatusBadRequest || se.Message != `touching "a/../b.go" is not a clean repo-relative path` {
		t.Fatalf("err = %v, want the 400 with the server's message", err)
	}
}

// bigList answers the list route with n sessions whose session.open body
// is about size bytes each.
func bigList(n, size int) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		pad := strings.Repeat("x", size)
		writeString(w, `{"$schema":"s","sessions":[`)
		for i := range n {
			if i > 0 {
				writeString(w, ",")
			}
			writeString(w, fmt.Sprintf(`{"sessionId":"s%d","agent":"Claude Code","owner":{"login":"bob","identity":{}},"lastEventAt":"2026-11-09T10:00:00Z","open":{"agent":"Claude Code","pad":%q}}`, i, pad))
		}
		writeString(w, `]}`)
	}
}

func newListClient(t *testing.T, h http.Handler) *livestream.Client {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle("GET /api/v0/repos/{repo}/stream/sessions", h)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	c := livestream.NewClient(livestream.Config{Credentials: &fakeCreds{token: goodToken, apiURL: srv.URL, repoID: testRepo}})
	t.Cleanup(c.Close)
	return c
}

func TestALargeListIsRead(t *testing.T) {
	t.Parallel()
	// Three sessions with a 2 MiB session.open each: over the 4 MiB an
	// overlaps answer may take, well within a list's bound.
	c := newListClient(t, bigList(3, 2<<20))
	got, err := c.LiveSessions(t.Context(), nil)
	if err != nil || len(got) != 3 {
		t.Fatalf("LiveSessions = %d sessions, %v", len(got), err)
	}
	for _, s := range got {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(s.Raw, &fields); err != nil || fields["sessionId"] == nil || fields["open"] != nil || len(s.Raw) > 1024 {
			t.Fatalf("Raw kept %d bytes: %v, %v", len(s.Raw), fields["sessionId"], err)
		}
	}
}

func TestAListOverItsBoundFailsCleanly(t *testing.T) {
	t.Parallel()
	c := newListClient(t, bigList(33, 2<<20)) // 66 MiB
	if got, err := c.LiveSessions(t.Context(), nil); err == nil || !strings.Contains(err.Error(), "over") {
		t.Fatalf("LiveSessions = %d sessions, %v; want the answer refused as too large", len(got), err)
	}
}

func TestARefusalsMessageIsCut(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("é", 150) // 300 bytes; byte 200 is the start of a rune
	odd := "x" + long                // byte 200 is inside a rune
	for name, body := range map[string]string{
		"json":     `{"error":"` + odd + `"}`,
		"not json": odd,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := newListClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusBadRequest)
				writeString(w, body)
			}))
			_, err := c.LiveSessions(t.Context(), nil)
			var se *livestream.ReadError
			if !errors.As(err, &se) || len(se.Message) > 200 || !utf8.ValidString(se.Message) || !strings.HasPrefix(odd, se.Message) || len(se.Message) < 190 {
				t.Fatalf("err = %v; want the message cut to 200 bytes at a rune", err)
			}
		})
	}
}
