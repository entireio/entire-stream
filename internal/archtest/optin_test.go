package archtest

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/livecmd"
	"github.com/entireio/entire-stream/internal/streamcmd"
	"github.com/entireio/entire-stream/internal/streamobserver"
)

// With both paths' hooks installed in one checkout, every Claude hook runs
// `entire stream hook` and `entire live hook`. A Claude started by `entire
// live claude` carries only the live stream's variable: the prototype's hook
// sends nothing, and the live one reaches the live receiver.
func TestOptInVariablesAreSeparate(t *testing.T) {
	if claude.Env == streamobserver.Env || !strings.HasPrefix(claude.Env, "ENTIRE_") {
		t.Fatalf("live %s, prototype %s: want separate variables, the live one forwarded by Entire (ENTIRE_*)", claude.Env, streamobserver.Env)
	}
	got := make(chan string, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- r.URL.Path
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()
	t.Setenv(streamobserver.Env, "")
	t.Setenv(claude.Env, srv.URL+claude.HookPath+"#"+strings.Repeat("a", 64))
	const payload = `{"session_id":"s1","transcript_path":"/t/s1.jsonl","cwd":"/repo","hook_event_name":"SessionStart"}`

	if err := streamcmd.Run(t.Context(), []string{"hook"}, strings.NewReader(payload), io.Discard, io.Discard, false); err != nil {
		t.Fatal(err)
	}
	select {
	case p := <-got:
		t.Fatalf("the prototype's hook delivered to %s", p)
	case <-time.After(300 * time.Millisecond):
	}
	// The hook gives up after 150 ms: a loaded machine may need a retry.
	for range 5 {
		if err := livecmd.Run(t.Context(), []string{"hook"}, strings.NewReader(payload), io.Discard, io.Discard, false); err != nil {
			t.Fatal(err)
		}
		select {
		case p := <-got:
			if p != claude.HookPath {
				t.Fatalf("the live hook delivered to %s", p)
			}
			return
		case <-time.After(time.Second):
		}
	}
	t.Fatal("the live hook delivered nothing")
}
