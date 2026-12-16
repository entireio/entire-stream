package livestream_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// shareModel models entire-api's owner share route of one session, behind
// a bearer token: POST answers answer (or refusal), DELETE 204; a stale
// token gets 401.
type shareModel struct {
	mu      sync.Mutex
	answer  string
	refusal int
	// wrongCell is how many 409 refusals are wrong_cell before the rest
	// are refusal's.
	wrongCell int
	methods   []string
}

// writeProblem refuses as entire-api's v1 routes do: application/problem+json.
func writeProblem(w http.ResponseWriter, status int, code, detail string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(map[string]any{
		"type": "https://entire.com/errors/" + code, "title": http.StatusText(status),
		"status": status, "detail": detail, "code": code, "request_id": "req-1",
	}); err != nil {
		return // the client went away
	}
}

func (m *shareModel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.methods = append(m.methods, r.Method)
	switch {
	case r.Header.Get("Authorization") != "Bearer "+goodToken:
		w.WriteHeader(http.StatusUnauthorized)
	case r.Method == http.MethodDelete:
		w.WriteHeader(http.StatusNoContent)
	case m.refusal == http.StatusConflict && m.wrongCell > 0:
		m.wrongCell--
		writeProblem(w, m.refusal, "wrong_cell", "this cell's placement is not the repo group's processing primary")
	case m.refusal == http.StatusConflict:
		writeProblem(w, m.refusal, livestream.CodePublicSharingDisabled, "Public sharing is disabled for this repo")
	case m.refusal != 0:
		writeProblem(w, m.refusal, "not_found", "no live session with that id")
	default:
		w.Header().Set("Content-Type", "application/json")
		writeString(w, m.answer)
	}
}

func newShareModel(t *testing.T, answer string) (*shareModel, *fakeCreds, *livestream.Client) {
	t.Helper()
	m := &shareModel{answer: answer}
	mux := http.NewServeMux()
	mux.Handle("/api/v1/repos/"+testRepo+"/stream/sessions/s1/share", m)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	creds := &fakeCreds{token: goodToken, apiURL: srv.URL, repoID: testRepo}
	c := livestream.NewClient(livestream.Config{Credentials: creds})
	t.Cleanup(c.Close)
	return m, creds, c
}

// sharedPath is the path of the share the tests' server gives.
const sharedPath = "/live/c1/abc"

// Share POSTs (a stale token refreshed once), and its path is the server's
// sharePath, or /live/<cell>/<shareId> when that is missing or not a plain
// /live/ path; Unshare DELETEs and reads the 204.
func TestShareAndUnshare(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ name, answer, path string }{
		{"sharePath", `{"shareId":"abc","cell":"c1","sharePath":"` + sharedPath + `"}`, sharedPath},
		{"no sharePath", `{"shareId":"abc","cell":"c1"}`, sharedPath},
		{"another site", `{"shareId":"abc","cell":"c1","sharePath":"//evil.example/live/x"}`, sharedPath},
		{"dot-dot", `{"shareId":"abc","cell":"c1","sharePath":"/live/../settings"}`, sharedPath},
		{"query", `{"shareId":"abc","cell":"c1","sharePath":"/live/c1/abc?x=1"}`, sharedPath},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m, creds, c := newShareModel(t, tt.answer)
			creds.token, creds.afterRefresh = staleToken, goodToken
			sh, err := c.Share(t.Context(), "s1")
			if err != nil {
				t.Fatal(err)
			}
			if sh.ShareID != "abc" || sh.Path() != tt.path {
				t.Fatalf("Share = %+v, path %q; want %q", sh, sh.Path(), tt.path)
			}
			if err := c.Unshare(t.Context(), "s1"); err != nil {
				t.Fatal(err)
			}
			m.mu.Lock()
			defer m.mu.Unlock()
			if want := []string{http.MethodPost, http.MethodPost, http.MethodDelete}; len(m.methods) != 3 || m.methods[0] != want[0] || m.methods[1] != want[1] || m.methods[2] != want[2] {
				t.Fatalf("methods %v, want %v", m.methods, want)
			}
		})
	}
}

// A refused share is a *ReadError with the problem's status, code and
// detail; an answer without a share ID is an error.
func TestShareRefusals(t *testing.T) {
	t.Parallel()
	m, _, c := newShareModel(t, `{"cell":"c1"}`)
	if _, err := c.Share(t.Context(), "s1"); err == nil {
		t.Fatal("an answer without a share ID was taken")
	}
	for _, status := range []int{http.StatusConflict, http.StatusNotFound, http.StatusInternalServerError} {
		m.mu.Lock()
		m.refusal = status
		m.mu.Unlock()
		_, err := c.Share(t.Context(), "s1")
		var re *livestream.ReadError
		if !errors.As(err, &re) || re.StatusCode != status {
			t.Fatalf("Share refused with %d: %v", status, err)
		}
		if status == http.StatusConflict && (re.Code != livestream.CodePublicSharingDisabled || re.Message != "Public sharing is disabled for this repo") {
			t.Fatalf("409 = %+v, want %s and its detail", re, livestream.CodePublicSharingDisabled)
		}
		if status == http.StatusNotFound && (re.Code != "not_found" || re.Message != "no live session with that id") {
			t.Fatalf("404 = %+v, want not_found and its detail", re)
		}
	}
}

// A problem+json wrong_cell refreshes the target once and sends the share
// again.
func TestShareWrongCell(t *testing.T) {
	t.Parallel()
	m, creds, c := newShareModel(t, `{"shareId":"abc","cell":"c1"}`)
	m.mu.Lock()
	m.refusal, m.wrongCell = http.StatusConflict, 1
	m.mu.Unlock()
	_, err := c.Share(t.Context(), "s1")
	var re *livestream.ReadError
	if !errors.As(err, &re) || re.Code != livestream.CodePublicSharingDisabled {
		t.Fatalf("Share after wrong_cell: %v, want the next refusal", err)
	}
	creds.mu.Lock()
	refreshed := creds.targetRefresh
	creds.mu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	if refreshed != 1 || len(m.methods) != 2 {
		t.Fatalf("target refreshed %d times over %v, want once over two POSTs", refreshed, m.methods)
	}
}

// AwaitOpen returns once the server acked session.open, also after the
// stream ended; a stream stopped before any ack fails it, as does a
// session never opened.
func TestAwaitOpen(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	s := h.open("s1", newFakeSource(session(2, true)...))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := h.c.AwaitOpen(ctx, "s1"); err != nil {
		t.Fatal(err)
	}
	if err := waitDone(t, s); err != nil {
		t.Fatal(err)
	}
	if err := h.c.AwaitOpen(ctx, "s1"); err != nil {
		t.Fatalf("AwaitOpen after the stream ended: %v", err)
	}
	if err := h.c.AwaitOpen(ctx, "never"); err == nil {
		t.Fatal("AwaitOpen of a session never opened succeeded")
	}

	h.fs.setDown("s2", true)
	s2 := h.open("s2", newFakeSource(session(1, false)...))
	short, cancelShort := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancelShort()
	if err := h.c.AwaitOpen(short, "s2"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("AwaitOpen while the server is down: %v, want the deadline", err)
	}
	s2.Stop()
	if err := h.c.AwaitOpen(ctx, "s2"); !errors.Is(err, livestream.ErrStopped) {
		t.Fatalf("AwaitOpen of a stream stopped before its ack: %v, want ErrStopped", err)
	}
}
