package acpchat

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// When the session stream can't be opened, answers from the browser view
// can't arrive, so the terminal doesn't offer that.
func TestNoBrowserOfferWithoutSessionStream(t *testing.T) {
	_, ts := newDebug(t)
	noStream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			http.Error(w, "no streams today", http.StatusServiceUnavailable)
			return
		}
		r.URL.Path = "/acp"
		ts.Config.Handler.ServeHTTP(w, r)
	}))
	t.Cleanup(noStream.Close)

	a := &fakeAgent{permission: true}
	out, err := askRun(t, a, Options{Server: noStream.URL + "/acp"}, "y")
	if err != nil {
		t.Fatal(err)
	}
	s := out.String()
	if !strings.Contains(s, "[mirror] session stream") {
		t.Errorf("no warning about the stream:\n%s", s)
	}
	if strings.Contains(s, "answer in the browser view") {
		t.Errorf("offered browser answers without a stream:\n%s", s)
	}
	if got := string(<-a.got); got != `{"outcome":{"optionId":"allow","outcome":"selected"}}` {
		t.Errorf("permission = %s", got)
	}
}
