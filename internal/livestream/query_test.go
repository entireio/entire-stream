package livestream_test

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// apiModel models entire-api's live-session reads: the overlaps route and
// the list route with its touching filter, behind a bearer token.
type apiModel struct {
	mu       sync.Mutex
	token    string            // accepted token
	repo     string            // accepted repo; another gets 409 wrong_cell
	answer   map[string]string // body by path
	requests []*http.Request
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
	default:
		body, ok := m.answer[r.URL.Path]
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"code": "not_found", "message": "no such session"})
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
		"/api/v0/repos/repo-1/stream/sessions": `{"sessions":[{"sessionId":"s1","agent":"Claude Code","owner":{"login":"bob","identity":{}},"lastEventAt":"2026-11-09T10:00:00.000Z","touching":["a b.go"]}]}`,
	})
	const spaced = "a b.go"
	got, err := c.LiveSessions(t.Context(), []string{spaced, "c&d.go"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].SessionID != "s1" || *got[0].Owner.Login != "bob" || !slices.Equal(got[0].Touching, []string{spaced}) || len(got[0].Raw) == 0 {
		t.Fatalf("LiveSessions = %+v", got)
	}
	if q := m.touchingAsked(0); !slices.Equal(q, []string{spaced, "c&d.go"}) {
		t.Fatalf("touching sent as %q", q)
	}
	if _, err := c.LiveSessions(t.Context(), make([]string, livestream.MaxTouching+1)); err == nil {
		t.Fatal("too many paths were asked")
	}
}

func TestReadsRefreshOnceAfter401AndWrongCell(t *testing.T) {
	t.Parallel()
	answer := map[string]string{"/api/v0/repos/repo-1/stream/sessions": `{"sessions":[]}`}
	_, creds, c := newAPIModel(t, answer)
	creds.token, creds.afterRefresh = "stale", goodToken
	creds.repoID, creds.freshRepoID = "old-repo", testRepo
	if _, err := c.LiveSessions(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if token, target := creds.refreshes(); token != 1 || target != 1 {
		t.Fatalf("refreshed the token %d and the target %d times, want once each", token, target)
	}
	// Still refused after a refresh: the login is refused, and the
	// client's streams go on (nothing else stops).
	creds.token, creds.afterRefresh = "bad", "bad"
	if _, err := c.LiveSessions(t.Context(), nil); !errors.Is(err, livestream.ErrUnauthorized) {
		t.Fatalf("err = %v, want ErrUnauthorized", err)
	}
	if c.Fatal() != nil {
		t.Fatal("a refused read stopped the client")
	}
}

func TestReadsNeverFollowARedirect(t *testing.T) {
	t.Parallel()
	var hit bool
	elsewhere := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hit = true }))
	t.Cleanup(elsewhere.Close)
	srv := httptest.NewServer(http.RedirectHandler(elsewhere.URL, http.StatusTemporaryRedirect))
	t.Cleanup(srv.Close)
	c := livestream.NewClient(livestream.Config{Credentials: &fakeCreds{token: goodToken, apiURL: srv.URL, repoID: testRepo}})
	t.Cleanup(c.Close)
	_, err := c.Overlaps(t.Context(), "s1")
	var se *livestream.ReadError
	if !errors.As(err, &se) || se.StatusCode != http.StatusTemporaryRedirect || hit {
		t.Fatalf("err = %v (redirect followed: %v), want the 307 as a refusal", err, hit)
	}
}

func TestOverlapsOfAnUnknownSessionAreAnError(t *testing.T) {
	t.Parallel()
	_, _, c := newAPIModel(t, nil)
	_, err := c.Overlaps(t.Context(), "nope")
	var se *livestream.ReadError
	if !errors.As(err, &se) || se.StatusCode != http.StatusNotFound || se.Code != "not_found" {
		t.Fatalf("err = %v, want the 404", err)
	}
}
