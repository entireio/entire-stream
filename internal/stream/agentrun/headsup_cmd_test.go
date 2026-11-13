package agentrun_test

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/claude"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// otherOverlap is an answer with bob's live session "other" having edited
// path, ago before now (no time when ago is 0).
func otherOverlap(path string, ago time.Duration) string {
	at := ""
	if ago > 0 {
		at = `,"lastEditAt":"` + time.Now().Add(-ago).UTC().Format(time.RFC3339) + `"`
	}
	return `{"overlaps":[{"path":"` + path + `","sessionId":"other","familyRoot":"other","owner":{"id":"u2","login":"bob"}` + at + `,"own":false}]}`
}

// attach of a Claude session tells its person (the status log) of its
// overlaps; --no-heads-up asks nothing.
func TestAttachTellsThePerson(t *testing.T) {
	agentrun.SetHeadsUpEvery(t, 50*time.Millisecond)
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	in, api := streamtest.NewIngest(t)
	home := filepath.Join(t.TempDir(), "claude-home")
	streamtest.LiveEnv(t, repo, "", api, home)
	const id = "44444444-4444-4444-8444-444444444444"
	in.SetOverlaps(otherOverlap("a.go", 0))
	path := filepath.Join(home, "projects", streamtest.ClaudeProjectDir(repo), id+".jsonl")
	streamtest.AppendTo(t, path, streamtest.ClaudeLine(repo, id, 1))
	attach := func(o agentrun.Options) (stop func() error) {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- claude.Attach(ctx, o, "claude:"+id, id, io.Discard) }()
		return func() error { cancel(); return <-done }
	}

	const told = `heads-up: "bob"'s live session also edited "a.go" and is still running. (session other)`
	stop := attach(agentrun.Options{})
	streamtest.WaitFor(t, "the heads-up", func() bool { return strings.Contains(logsNow(repo), told) })
	if err := stop(); err != nil {
		t.Fatalf("attach: %v", err)
	}
	if asked := in.AskedFor(); slices.ContainsFunc(asked, func(s string) bool { return s != id }) {
		t.Fatalf("overlaps asked for %q", asked)
	}

	n := len(in.AskedFor())
	stop = attach(agentrun.Options{NoHeadsUp: true})
	streamtest.AppendTo(t, path, streamtest.ClaudeLine(repo, id, 2))
	streamtest.WaitFor(t, "the new line", func() bool { return len(in.Stored(id)) == 3 })
	time.Sleep(200 * time.Millisecond) // questions every 50 ms would come by now
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if got := len(in.AskedFor()); got != n {
		t.Fatalf("--no-heads-up asked %d more times", got-n)
	}
}

// logsNow is what the checkout's status logs hold, for a wait: "" on a
// failure.
func logsNow(repo string) string {
	logs := filepath.Join(repo, agentrun.LogsDir)
	entries, _ := os.ReadDir(logs) //nolint:errcheck // none yet
	var all strings.Builder
	for _, e := range entries {
		data, _ := os.ReadFile(filepath.Join(logs, e.Name())) //nolint:errcheck // being written
		all.Write(data)
	}
	return all.String()
}
