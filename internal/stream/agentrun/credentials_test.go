package agentrun_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// The passive stream's client streams with the checkout's own credentials:
// after a 401 it takes the token `entire` gives now and sends again at
// once, calling nothing but the route it reads (the console's login wait,
// StartConsoleStreaming's only, would first probe entire-api with the new
// token on a host route).
func TestPassiveStreamRefreshesWithTheCheckoutsToken(t *testing.T) {
	dir := streamtest.Checkout(t)
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("tok-1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	entire := streamtest.Script(t, "entire",
		`for a in "$@"; do [ "$a" = token ] && { cat '`+tokenFile+`'; exit 0; }; done; echo "unexpected $*" >&2; exit 2`+"\n")
	var mu sync.Mutex
	var seen []string // route and token of each request
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		mu.Lock()
		seen = append(seen, r.Method+" "+r.URL.Path+" "+token)
		mu.Unlock()
		switch {
		case !strings.HasSuffix(r.URL.Path, "/stream/sessions"):
			http.NotFound(w, r)
		case token == "tok-1": // expired; the person logs in again
			_ = os.WriteFile(tokenFile, []byte("tok-2\n"), 0o600) //nolint:errcheck // the test sees the token sent next
			w.WriteHeader(http.StatusUnauthorized)
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"sessions":[]}`) //nolint:errcheck // the client reports it
		}
	}))
	t.Cleanup(srv.Close)
	t.Setenv("PATH", filepath.Dir(entire)+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv(agentrun.APIEnv, srv.URL)
	t.Setenv("ENTIRE_STREAM_REPO_ID", "01M5CMNQ3J4T730J7VG190KSD0")
	project, err := agentrun.ResolveCheckout(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	status := agentrun.NewStatus(io.Discard, "Claude", "claude", "")
	s, err := agentrun.StartStreaming(t.Context(), agentrun.Options{}, project, "", status, "entire stream claude")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Client.Close()
	if _, err := s.Client.LiveSessions(t.Context(), nil); err != nil {
		t.Fatalf("after the 401: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if want := []string{"tok-1", "tok-2"}; !slices.Equal(tokens(seen), want) || len(seen) != 2 {
		t.Fatalf("requests %q, want the read with tok-1, then at once with tok-2 (no probe)", seen)
	}
}

func tokens(seen []string) []string {
	out := make([]string, 0, len(seen))
	for _, s := range seen {
		out = append(out, s[strings.LastIndex(s, " ")+1:])
	}
	return out
}
