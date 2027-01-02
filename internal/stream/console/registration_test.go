package console

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// A retry that cannot fit in the registration window leaves the plugin
// watching. The same fallback must never mask an ownership refusal.
func TestRegistrationBoundary(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusTooManyRequests, http.StatusForbidden} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			t.Parallel()
			_, api := newFakeConsoleAPI(t)
			var attempts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !strings.Contains(r.URL.Path, "/host/") {
					api.Config.Handler.ServeHTTP(w, r)
					return
				}
				if !strings.HasSuffix(r.URL.Path, "/host/register") {
					t.Errorf("unexpected control call %s", r.URL.Path)
				}
				attempts.Add(1)
				code := "rate_limited"
				if status == http.StatusForbidden {
					code = livestream.CodeNotOwner
				}
				w.Header().Set("Retry-After", "60")
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(status)
				writeTestJSON(t, w, struct {
					Code   string `json:"code"`
					Detail string `json:"detail"`
				}{code, "private detail\nforged entry"})
			}))
			defer srv.Close()
			client := livestream.NewClient(livestream.Config{Credentials: staticCreds{apiURL: srv.URL, repoID: testGroupULID, token: testToken}, StateDir: t.TempDir()})
			defer client.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var out bytes.Buffer
			var finished bool
			cfg := StdioConfig{Client: client, SessionID: "session-1", AgentName: testAgentName, Machine: testMachine, Finish: func() { finished = true }}
			err := RunStdio(ctx, cfg, strings.NewReader("{\"kind\":\"session.end\"}\n"), &out)
			if ctx.Err() != nil || attempts.Load() != 1 {
				t.Fatalf("attempts=%d context=%v", attempts.Load(), ctx.Err())
			}
			if status == http.StatusForbidden {
				he, ok := errors.AsType[*livestream.HostError](err)
				if !ok || he.Code != livestream.CodeNotOwner || strings.Contains(err.Error(), "private detail") || out.Len() != 0 || finished {
					t.Fatalf("owner refusal: %v, output %q, finished=%t", err, out.String(), finished)
				}
				return
			}
			var msg stdioOutMsg
			if err != nil || json.Unmarshal(out.Bytes(), &msg) != nil || msg.Kind != "console.unavailable" || msg.SessionID != cfg.SessionID || !finished {
				t.Fatalf("watch fallback: %v, output %q, finished=%t", err, out.String(), finished)
			}
		})
	}
}
