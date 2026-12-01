package livestream

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

// staticCreds is a fixed token ("tok") and target, for the package's own
// tests of the console calls.
type staticCreds struct{ api, repo string }

func (c staticCreds) Token(context.Context) (string, error) { return "tok", nil }
func (c staticCreds) Target(context.Context) (string, string, error) {
	return c.api, c.repo, nil
}
func (staticCreds) RefreshToken(context.Context) error  { return nil }
func (staticCreds) RefreshTarget(context.Context) error { return nil }

// call sends a JSON body with the bearer token and decodes the answer; a
// 409 with a code is a *ReadError carrying it.
func TestCallPostsJSON(t *testing.T) {
	t.Parallel()
	var got struct {
		method, auth, ctype string
		body                map[string]int64
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.method, got.auth, got.ctype = r.Method, r.Header.Get("Authorization"), r.Header.Get("Content-Type")
		got.body = nil
		if err := json.NewDecoder(r.Body).Decode(&got.body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if got.body["seq"] == 9 {
			w.WriteHeader(http.StatusConflict)
			writeString(t, w, `{"code":"undelivered","message":"too late"}`)
			return
		}
		writeString(t, w, `{"ok":true}`)
	}))
	t.Cleanup(srv.Close)
	c := NewClient(Config{Credentials: staticCreds{api: srv.URL, repo: "R1"}})
	t.Cleanup(c.Close)
	var answer struct{ OK bool }
	if err := c.call(t.Context(), http.MethodPost, "/stream/sessions/s1/host/ack", nil, map[string]int64{"seq": 1}, 1<<10, &answer); err != nil || !answer.OK {
		t.Fatalf("call = %v, answer %+v", err, answer)
	}
	if got.method != http.MethodPost || got.auth != "Bearer tok" || got.ctype != "application/json" || got.body["seq"] != 1 {
		t.Fatalf("request %+v", got)
	}
	err := c.call(t.Context(), http.MethodPost, "/stream/sessions/s1/host/ack", nil, map[string]int64{"seq": 9}, 1<<10, nil)
	re, ok := errors.AsType[*ReadError](err)
	if !ok || re.StatusCode != http.StatusConflict || re.Code != "undelivered" || re.Message != "too late" {
		t.Fatalf("err = %v, want a 409 undelivered ReadError", err)
	}
}

// writeString writes s as an answer, failing t on an error.
func writeString(t *testing.T, w io.Writer, s string) {
	t.Helper()
	if _, err := io.WriteString(w, s); err != nil {
		t.Error(err)
	}
}
