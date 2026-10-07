package acpdebug

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestLoopbackOnly(t *testing.T) {
	h := LoopbackOnly(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	for host, want := range map[string]int{
		"127.0.0.1:8787":     http.StatusOK,
		"127.0.0.2":          http.StatusOK,
		"localhost:8787":     http.StatusOK,
		"LocalHost.":         http.StatusOK,
		"app.localhost:1":    http.StatusOK,
		"[::1]:8787":         http.StatusOK,
		"evil.example:8787":  http.StatusForbidden,
		"192.168.1.5:8787":   http.StatusForbidden,
		"localhost.evil.com": http.StatusForbidden,
		"":                   http.StatusForbidden,
	} {
		r := httptest.NewRequest(http.MethodGet, "/debug/messages/1", nil)
		r.Host = host
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		if rec.Code != want {
			t.Errorf("Host %q: got %d, want %d", host, rec.Code, want)
		}
	}
}
