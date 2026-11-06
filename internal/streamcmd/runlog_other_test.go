//go:build !windows

package streamcmd

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

// Logs are not pruned on Windows yet (follow-up 14).

// Starting a run removes the session logs (and those moved aside) beyond
// the keepLogs most recently written, except one a run still writes (it
// holds the log) whatever its age; an earlier build's per-run logs whose
// process exited; and no other file.
func TestRunLogPrunesIdleLogsOnly(t *testing.T) {
	t.Parallel()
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
