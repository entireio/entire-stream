package agentrun_test

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"runtime"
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

// The person of `entire stream claude` hears of a new overlap once, in the
// status log and on the desktop; claude's arguments are its own (it is
// only observed). Only the root session is asked about.
func TestClaudePersonGetsTheHeadsUp(t *testing.T) {
	agentrun.SetHeadsUpEvery(t, 50*time.Millisecond)
	shown := agentrun.RecordNotifications(t)
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	in.SetOverlaps(otherOverlap("notes.txt", 3*time.Minute))
	r := streamtest.WritingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"; sleep 0.5`+"\n")
	var term streamtest.SyncBuffer
	if err := claude.Run(t.Context(), append(r.Args, "--", "-p", "x"), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("%v\n%s", err, term.String())
	}
	const told = `"bob"'s live session also edited "notes.txt" 3 min ago and is still running.`
	logs := streamtest.StatusLogs(t, dir)
	if line := "heads-up: " + told + " (session other)"; strings.Count(logs, line) != 1 {
		t.Errorf("the status log has %q %d times:\n%s", line, strings.Count(logs, line), logs)
	}
	if runtime.GOOS == "darwin" || runtime.GOOS == "linux" {
		if got := shown(); !slices.Equal(got, []string{told}) {
			t.Errorf("desktop notifications %q, want %q once", got, told)
		}
	}
	args := r.AgentArgs(t)
	if len(args) < 2 || !slices.Equal(args[2:], []string{"-p", "x"}) {
		t.Fatalf("claude got %q, want --session-id then its own arguments", args)
	}
	id := args[1]
	if asked := in.AskedFor(); len(asked) == 0 || slices.ContainsFunc(asked, func(s string) bool { return s != id }) {
		t.Errorf("overlaps asked for %q, want only the root session %s", asked, id)
	}
}

// --no-heads-up: no questions about overlaps.
func TestNoHeadsUpAsksNothing(t *testing.T) {
	agentrun.SetHeadsUpEvery(t, 50*time.Millisecond)
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	in.SetOverlaps(`{"overlaps":[]}`)
	r := streamtest.WritingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"; sleep 0.5`+"\n")
	var term streamtest.SyncBuffer
	if err := claude.Run(t.Context(), append(r.Args, "--no-heads-up", "--", "-p", "x"), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("%v\n%s", err, term.String())
	}
	if asked := in.AskedFor(); len(asked) != 0 {
		t.Fatalf("overlaps asked for %q", asked)
	}
	if logs := streamtest.StatusLogs(t, dir); strings.Contains(logs, "heads-up") {
		t.Fatalf("status log:\n%s", logs)
	}
}

// A claude subcommand (claude mcp …) runs no session: its stream never
// starts, so nothing is asked or said.
func TestClaudeSubcommandAsksNothing(t *testing.T) {
	agentrun.SetHeadsUpEvery(t, 50*time.Millisecond)
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	in.SetOverlaps(`{"overlaps":[]}`)
	r := streamtest.WritingClaude(t, dir, api, "sleep 0.3\n")
	var term streamtest.SyncBuffer
	_ = claude.Run(t.Context(), append(r.Args, "--", "mcp", "list"), strings.NewReader(""), &term, &term) //nolint:errcheck // no session streams: only the heads-up is checked
	if asked := in.AskedFor(); len(asked) != 0 {
		t.Fatalf("overlaps asked for %q", asked)
	}
	if logs := streamtest.StatusLogs(t, dir); strings.Contains(logs, "heads-up") {
		t.Fatalf("status log:\n%s", logs)
	}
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
