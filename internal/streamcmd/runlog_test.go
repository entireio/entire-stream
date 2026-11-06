package streamcmd

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// Starting a run removes the session logs (and those moved aside) beyond
// the keepLogs most recently written, except one a run still writes (it
// holds the log) whatever its age; an earlier build's per-run logs whose
// process exited; and no other file.
func TestRunLogPrunesIdleLogsOnly(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("logs are not pruned on Windows yet (follow-up 14)")
	}
	repo := t.TempDir()
	exited := exec.CommandContext(t.Context(), "true")
	if err := exited.Run(); err != nil {
		t.Fatal(err)
	}
	dead, alive := exited.Process.Pid, os.Getpid()
	logs := filepath.Join(repo, logsDir)
	if err := os.MkdirAll(logs, 0o700); err != nil {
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
	legacy := func(pid int) string {
		return fmt.Sprintf("%s-%d-claude.log", t0.Format("20060102T150405.000Z"), pid)
	}
	// The oldest, but a run writes it: it holds the log.
	held := &statusWriter{w: io.Discard, agent: droidLabel, program: droidBinName}
	if err := held.toLog(filepath.Join(logs, "droid-held.log")); err != nil {
		t.Fatal(err)
	}
	defer held.summary(nil, t.TempDir())
	if err := os.Chtimes(filepath.Join(logs, "droid-held.log"), t0, t0); err != nil {
		t.Fatal(err)
	}
	want = append(want, "droid-held.log")
	write("claude-old.log", 1, false) // old and idle, moved aside too
	write("claude-old.log.1", 1, false)
	write("pi-gone.log.1", 2, false)  // only moved aside
	write("pi-new-123.log", 3, false) // a pending log a run left
	write(legacy(dead), 0, false)     // an earlier build's, exited
	write(legacy(dead)+".1", 0, false)
	write(legacy(alive), 0, true) // an earlier build's, running
	write("notes.txt", 0, true)
	for i := range keepLogs {
		write(fmt.Sprintf("droid-s%d.log", i), 10+i, true) // the newest, idle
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
// no ID yet, or an ID that is not a plain file name, gets a pending log of
// this process.
func TestRunLogNamesTheSession(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	pending := fmt.Sprintf("pi-new-%d.log", os.Getpid())
	for _, c := range []struct{ program, id, want string }{
		{claudeBinName, "41cd9a47-d430-4d90-8b44-8371747b4402", "claude-41cd9a47-d430-4d90-8b44-8371747b4402.log"},
		{cursorAgent, "k1", "cursor-k1.log"},
		{piBinName, "", pending},
		{piBinName, "../x", pending},
		{piBinName, ".hidden", pending},
	} {
		path, err := runLog(repo, c.program, c.id)
		if err != nil {
			t.Fatal(err)
		}
		if path != filepath.Join(repo, logsDir, c.want) {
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
		s.summary(nil, t.TempDir())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	header := fmt.Sprintf(" entire-stream %s (pid %d)\n", Version(), os.Getpid())
	first, second := strings.Index(string(data), "first run"), strings.Index(string(data), "second run")
	if strings.Count(string(data), header) != 2 || first < 0 || second < first ||
		!strings.Contains(string(data[first:second]), header) {
		t.Fatalf("log = %q, want each run after its own header", data)
	}
}

// A pending log is renamed after the session once it starts streaming,
// keeping what it holds, and the summary names it so; a second session (a
// Claude subagent) doesn't rename it again, and a log of that session
// already there is never replaced.
func TestNameLogRenamesAPendingLog(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	pending := filepath.Join(dir, logFile(piBinName, ""))
	var term bytes.Buffer
	s := &statusWriter{w: &term, agent: "Pi", program: piBinName}
	if err := s.toLog(pending); err != nil {
		t.Fatal(err)
	}
	s.line("before the ID")
	s.nameLog("0199-aaaa")
	s.nameLog("0199-bbbb")
	s.line("after the ID")
	s.line("live stream 0199-aaaa stopped: refused") // a problem: the terminal names the log
	s.summary(nil, t.TempDir())
	named := filepath.Join(dir, "pi-0199-aaaa.log")
	data, err := os.ReadFile(named)
	if err != nil || !strings.Contains(string(data), "before the ID") || !strings.Contains(string(data), "after the ID") {
		t.Fatalf("%s = %q, %v; want the whole run", named, data, err)
	}
	if _, err := os.Stat(pending); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the pending log %s is still there: %v", pending, err)
	}
	if !strings.Contains(term.String(), "details: "+named+"\n") {
		t.Errorf("the summary does not name %s:\n%s", named, term.String())
	}

	other := &statusWriter{w: io.Discard, agent: "Pi", program: piBinName}
	if err := other.toLog(pending); err != nil {
		t.Fatal(err)
	}
	other.nameLog("0199-aaaa")
	other.summary(nil, t.TempDir())
	if again, err := os.ReadFile(named); err != nil || string(again) != string(data) {
		t.Errorf("%s was replaced: %q, %v", named, again, err)
	}
	if kept, err := os.ReadFile(pending); err != nil || !strings.Contains(string(kept), "pi-0199-aaaa.log is there already") {
		t.Errorf("the second pending log = %q, %v; want it kept, saying why", kept, err)
	}
}

// Starting a run removes an earlier build's shared status log and the log
// it moved aside, without following a symbolic link there, and leaves its
// other state alone (streaming.json and its lock, which a run of that
// build may still hold).
func TestRunLogRemovesAnEarlierBuildsLogs(t *testing.T) {
	t.Parallel()
	repo, outside := t.TempDir(), t.TempDir()
	state := filepath.Join(repo, stateDir)
	if err := os.MkdirAll(state, 0o700); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(outside, "target.log")
	for _, p := range []string{target, filepath.Join(state, "stream.log"), filepath.Join(state, "streaming.json"), filepath.Join(state, "streaming.json.lock")} {
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(target, filepath.Join(state, "stream.log.1")); err != nil {
		t.Fatal(err)
	}

	if _, err := runLog(repo, claudeBinName, "c1"); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(state)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, e := range entries {
		got = append(got, e.Name())
	}
	if want := []string{"logs", "streaming.json", "streaming.json.lock"}; !slices.Equal(got, want) {
		t.Fatalf("%s holds %q, want %q", state, got, want)
	}
	if b, err := os.ReadFile(target); err != nil || string(b) != "x" {
		t.Fatalf("the link's target: %q, %v; want it untouched", b, err)
	}
}
