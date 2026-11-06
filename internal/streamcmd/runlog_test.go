package streamcmd

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// Starting a run removes the session logs (and those moved aside) beyond the
// keepLogs most recently written, except those of a session being streamed
// (its lock's record names a running process), whatever their age; and no
// other file.
func TestRunLogPrunesLogsOfSessionsNotStreamed(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	logs := filepath.Join(repo, logsDir)
	if err := os.MkdirAll(logs, 0o700); err != nil {
		t.Fatal(err)
	}
	streaming := livestream.NewClient(livestream.Config{StateDir: filepath.Join(repo, streamsDir), Holder: "entire stream claude"})
	defer streaming.Close()
	if err := streaming.Claim("held"); err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	var want []string
	write := func(n string, age int, keep bool) {
		p := filepath.Join(logs, n)
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, t0, t0.Add(time.Duration(age)*time.Minute)); err != nil {
			t.Fatal(err)
		}
		if keep {
			want = append(want, n)
		}
	}
	write("claude-held.log", 0, true) // the oldest, but its session is streamed
	write("claude-old.log", 1, false) // old and not streamed, moved aside too
	write("claude-old.log.1", 1, false)
	write("notes.txt", 0, true)
	for i := range keepLogs {
		write(fmt.Sprintf("droid-s%d.log", i), 10+i, true) // the newest
	}

	path, err := runLog(repo, claudeBinName, "c1")
	if err != nil {
		t.Fatal(err)
	}
	if path != filepath.Join(logs, "claude-c1.log") {
		t.Fatalf("runLog = %s, want claude-c1.log in %s", path, logs)
	}
	entries, err := os.ReadDir(logs)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, e := range entries {
		got = append(got, e.Name())
	}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("logs left %q, want %q", got, want)
	}
}

// A session's log is named after the agent and the session; a session with
// no ID yet, or an ID that is not a plain file name, has none.
func TestRunLogNamesTheSession(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	for _, c := range []struct{ program, id, want string }{
		{claudeBinName, "41cd9a47-d430-4d90-8b44-8371747b4402", "claude-41cd9a47-d430-4d90-8b44-8371747b4402.log"},
		{cursorAgent, "k1", "cursor-k1.log"},
		{piBinName, "", ""}, // a new session: none until its ID is known
		{piBinName, "../x", ""},
		{piBinName, ".hidden", ""},
	} {
		path, err := runLog(repo, c.program, c.id)
		if err != nil {
			t.Fatal(err)
		}
		if want := filepath.Join(repo, logsDir, c.want); c.want == "" && path != "" || c.want != "" && path != want {
			t.Errorf("runLog(%s, %q) = %s, want %s", c.program, c.id, path, c.want)
		}
	}
}

// Each run of a session appends to its log, after a line naming the build
// and the run's pid; an earlier run's lines stay.
func TestSessionLogAppendsEachRun(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "droid-d1.log")
	for _, run := range []string{"first run", "second run"} {
		s := &statusWriter{w: io.Discard, agent: droidLabel, program: droidBinName}
		if err := s.toLog(path); err != nil {
			t.Fatal(err)
		}
		s.line(run)
		s.summary(nil, t.TempDir(), false)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	header := fmt.Sprintf(" entire-stream %s (pid %d): %s\n", Version(), os.Getpid(), runStarted)
	first, second := strings.Index(string(data), "first run"), strings.Index(string(data), "second run")
	if strings.Count(string(data), header) != 2 || first < 0 || second < first ||
		!strings.Contains(string(data[first:second]), header) {
		t.Fatalf("log = %q, want each run after its own header", data)
	}
}

// Lines written before the log opens (a new Pi or Droid session's, until
// its ID is known) follow the run's first line, which is stamped no later
// than they are: the log's times never go back.
func TestSessionLogStartsAtTheRunsFirstLine(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "pi-p1.log")
	s := &statusWriter{w: io.Discard, agent: "Pi", program: "pi"}
	s.line("before the log opened")
	time.Sleep(1100 * time.Millisecond) // past a second: stamps have one-second precision
	if err := s.toLog(path); err != nil {
		t.Fatal(err)
	}
	s.summary(nil, t.TempDir(), false)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var last time.Time
	for _, l := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		stamp, _, _ := strings.Cut(l, " ")
		at, err := time.Parse(time.RFC3339, stamp)
		if err != nil {
			t.Fatalf("line %q: %v", l, err)
		}
		if at.Before(last) {
			t.Fatalf("log goes back in time at %q:\n%s", l, data)
		}
		last = at
	}
}
