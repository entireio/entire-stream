package stream

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/claude"
	"github.com/entireio/entire-stream/internal/stream/cursor"
	"github.com/entireio/entire-stream/internal/stream/droid"
	"github.com/entireio/entire-stream/internal/stream/pi"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// liveArg is list's --live.
const liveArg = "--live"

// Each agent's command gives the agent ENTIRE_STREAM_SELF, and list --live
// run with it (as the agent's shell commands are) marks the agent's own
// session "self", in --json and in the table, and no other session.
func TestTheAgentsOwnSessionIsSelf(t *testing.T) {
	for _, agent := range []struct {
		name  string
		start func(t *testing.T, dir, api, body string) streamtest.FakeRun
		write string // the fake agent's lines writing its session
	}{
		{claude.Name, streamtest.WritingClaude, `printf '%s\n' "$LINE" > "$TRANSCRIPT"`},
		{pi.Name, streamtest.WritingPi, `mkdir -p "$(dirname "$FILE")"; printf '%s\n%s\n%s\n' "$HDR" "$USER" "$ASSISTANT" > "$FILE"`},
		{droid.Name, streamtest.WritingDroid, `printf '%s\n%s\n%s\n' "$HDR" "$USER" "$ASSISTANT" > "$FILE"`},
		{cursor.Name, streamtest.WritingCursor, `mkdir -p "$TDIR"; printf '%s\n' "$U1" "$A1" > "$T"`},
	} {
		t.Run(agent.name, func(t *testing.T) {
			dir := streamtest.Checkout(t)
			in, api := streamtest.NewIngest(t)
			base := t.TempDir()
			selfFile, done := filepath.Join(base, "self"), filepath.Join(base, "done")
			r := agent.start(t, dir, api, agent.write+`
printf '%s' "$ENTIRE_STREAM_SELF" > '`+selfFile+`.tmp' && mv '`+selfFile+`.tmp' '`+selfFile+`'
for i in $(seq 400); do [ -e '`+done+`' ] && break; sleep 0.05; done
`)
			var term streamtest.SyncBuffer
			ran := make(chan error, 1)
			go func() {
				ran <- Run(t.Context(), append([]string{r.Command}, r.Args...), strings.NewReader(""), &term, &term)
			}()
			finish := func() {
				_ = os.WriteFile(done, nil, 0o600) //nolint:errcheck // the agent then exits at the latest after its wait
				if err := <-ran; err != nil {
					t.Errorf("%s: %v\n%s", agent.name, err, term.String())
				}
			}
			var self []byte
			for i := 0; len(in.IDs()) == 0 || self == nil; i++ {
				if i == 400 {
					finish()
					t.Fatalf("the session never streamed or the agent never wrote its environment:\n%s", term.String())
				}
				time.Sleep(25 * time.Millisecond)
				self, _ = os.ReadFile(selfFile) //nolint:errcheck // not yet
			}
			id := in.IDs()[0]
			repo, err := filepath.EvalSymlinks(dir)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.HasSuffix(string(self), ":"+repo) {
				t.Errorf("ENTIRE_STREAM_SELF = %q, want the run and %s", self, repo)
			}

			// list --live, from the agent's environment.
			t.Setenv(agentrun.SelfEnv, string(self))
			t.Setenv("ENTIRE_STREAM_API", listServer(t, id, "other"))
			var out, errout strings.Builder
			err = Run(t.Context(), []string{listCmd, liveArg, "--json"}, strings.NewReader(""), &out, &errout)
			table := new(strings.Builder)
			tableErr := Run(t.Context(), []string{listCmd, liveArg}, strings.NewReader(""), table, &errout)
			finish()
			if err != nil || tableErr != nil {
				t.Fatalf("%v, %v\n%s", err, tableErr, errout.String())
			}
			if got := selfIDs(t, out.String()); len(got) != 1 || got[0] != id {
				t.Fatalf("self sessions %q, want %s:\n%s", got, id, out.String())
			}
			for _, line := range strings.Split(table.String(), "\n") {
				if strings.HasPrefix(line, id+" ") != strings.Contains(line, "(this session)") {
					t.Fatalf("the table marks:\n%s", table.String())
				}
			}
		})
	}
}

// listServer is entire-api's list route answering the sessions ids, live
// in Claude Code, and returns its URL.
func listServer(t *testing.T, ids ...string) string {
	t.Helper()
	var items []string
	for _, id := range ids {
		items = append(items, fmt.Sprintf(`{"sessionId":%q,"agent":"Claude Code","owner":{"login":"ann"},"lastEventAt":"2026-11-09T10:00:00.000Z"}`, id))
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"sessions":[`+strings.Join(items, ",")+`]}`) //nolint:errcheck // the test fails on what it reads
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// selfIDs is the sessions list --live --json printed marked "self".
func selfIDs(t *testing.T, out string) []string {
	t.Helper()
	var got struct {
		Sessions []struct {
			SessionID string `json:"sessionId"`
			Self      *bool  `json:"self"`
		} `json:"sessions"`
	}
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	var ids []string
	for _, s := range got.Sessions {
		if s.Self != nil {
			if !*s.Self {
				t.Fatalf(`"self": false printed: %s`, out)
			}
			ids = append(ids, s.SessionID)
		}
	}
	return ids
}
