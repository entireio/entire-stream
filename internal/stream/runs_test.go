package stream

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/claude"
	"github.com/entireio/entire-stream/internal/stream/pi"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// `entire stream claude` and `entire stream pi` running at once on one
// checkout each log to their session's file: neither's lines reach the
// other's log (which one of them would rotate under the other).
func TestConcurrentRunsKeepTheirOwnLogs(t *testing.T) {
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	in, api := streamtest.NewIngest(t)
	done := filepath.Join(t.TempDir(), "done")
	// Pi first: streamtest.WritingClaude then sets Claude's home to its fake's.
	// pi runs until its session's start is in a log, claude until pi exited.
	p := streamtest.WritingPi(t, dir, api, `mkdir -p "$(dirname "$FILE")"; printf '%s\n%s\n%s\n' "$HDR" "$USER" "$ASSISTANT" > "$FILE"
for i in $(seq 400); do grep -rqs 'Streaming Pi session' '`+filepath.Join(repo, agentrun.StateDir)+`' && break; sleep 0.05; done
`)
	c := streamtest.WritingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"
for i in $(seq 400); do [ -e '`+done+`' ] && break; sleep 0.05; done
`)

	var claudeTerm streamtest.SyncBuffer
	claudeErr := make(chan error, 1)
	go func() {
		claudeErr <- Run(t.Context(), append([]string{c.Command}, append(c.Args, "--no-heads-up")...), strings.NewReader(""), &claudeTerm, &claudeTerm) // no hook: its check reads the system's Claude settings
	}()
	// Pi starts once Claude's session streams, while claude still runs.
	for i := 0; len(in.IDs()) == 0; i++ {
		if i == 400 {
			t.Fatalf("Claude's session never streamed:\n%s", claudeTerm.String())
		}
		time.Sleep(25 * time.Millisecond)
	}
	var piTerm streamtest.SyncBuffer
	piErr := Run(t.Context(), append([]string{p.Command}, p.Args...), strings.NewReader(""), &piTerm, &piTerm)
	if err := os.WriteFile(done, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := <-claudeErr; err != nil {
		t.Fatalf("claude: %v\n%s", err, claudeTerm.String())
	}
	if piErr != nil {
		t.Fatalf("pi: %v\n%s", piErr, piTerm.String())
	}

	args := c.AgentArgs(t)
	i := slices.Index(args, "--session-id")
	if i < 0 || i+1 == len(args) {
		t.Fatalf("claude ran with %q, want a --session-id", args)
	}
	claudeLog := streamtest.CheckRunLog(t, dir, claudeTerm.String(), claude.Name, args[i+1], agentrun.Version())
	piLog := streamtest.CheckRunLog(t, dir, piTerm.String(), pi.Name, streamtest.FakePiID, agentrun.Version())
	if claudeLog == piLog {
		t.Fatalf("both runs log to %s", claudeLog)
	}
	for _, l := range []struct{ path, own, other string }{
		{claudeLog, "Streaming Claude session", "Streaming Pi session"},
		{piLog, "Streaming Pi session", "Streaming Claude session"},
	} {
		data, err := os.ReadFile(l.path)
		if err != nil || !strings.Contains(string(data), l.own) || strings.Contains(string(data), l.other) {
			t.Errorf("%s: %v; want %q and not %q in:\n%s", l.path, err, l.own, l.other, data)
		}
	}
}
