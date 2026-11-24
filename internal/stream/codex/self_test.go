package codex

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// codex gets ENTIRE_STREAM_SELF too, and its session, once Codex saved it
// and it streams, is the one list --live marks "self".
func TestCodexsOwnSessionIsSelf(t *testing.T) {
	base := t.TempDir()
	selfFile, done := filepath.Join(base, "self"), filepath.Join(base, "done")
	e := newCodexEnv(t, `start
add "$TURN"
printf '%s' "$ENTIRE_STREAM_SELF" > '`+selfFile+`.tmp' && mv '`+selfFile+`.tmp' '`+selfFile+`'
for i in $(seq 400); do [ -e '`+done+`' ] && break; sleep 0.05; done
`)
	t.Setenv("TURN", e.turnFile(t, 1, "hi"))
	var term streamtest.SyncBuffer
	ran := make(chan error, 1)
	go func() { ran <- run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term) }()
	defer func() {
		_ = os.WriteFile(done, nil, 0o600) //nolint:errcheck // the fake then exits after its wait at the latest
		if err := <-ran; err != nil {
			t.Errorf("%v\n%s", err, term.String())
		}
	}()
	var self []byte
	for i := 0; len(e.in.Stored(e.id)) == 0 || self == nil; i++ {
		if i == 400 {
			t.Fatalf("the session never streamed or codex never wrote its environment:\n%s", term.String())
		}
		time.Sleep(25 * time.Millisecond)
		self, _ = os.ReadFile(selfFile) //nolint:errcheck // not yet
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"sessions":[{"sessionId":"`+e.id+`","agent":"Codex"},{"sessionId":"`+otherID+`","agent":"Codex"}]}`) //nolint:errcheck // the test fails on what it reads
	}))
	defer srv.Close()
	t.Setenv("ENTIRE_STREAM_API", srv.URL)
	t.Setenv(agentrun.SelfEnv, string(self))
	var out, errout bytes.Buffer
	if err := agentrun.ListLive(t.Context(), agentrun.ListLiveOptions{JSON: true}, nil, &out, &errout); err != nil {
		t.Fatalf("%v\n%s", err, errout.String())
	}
	want := `{"sessions":[{"agent":"Codex","self":true,"sessionId":"` + e.id + `"},{"agent":"Codex","sessionId":"` + otherID + `"}]}` + "\n"
	if out.String() != want {
		t.Fatalf("printed %s, want %s", out.String(), want)
	}
}
