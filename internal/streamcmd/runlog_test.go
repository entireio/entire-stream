package streamcmd

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

// Each run's log is its own file; starting a run removes the logs (and
// those moved aside) of exited runs before the newest keepLogs, and keeps
// those of runs still running whatever their age, and other files.
func TestRunLogPrunesExitedRunsOnly(t *testing.T) {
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
	name := func(i, pid int) string {
		return fmt.Sprintf("%s-%d-claude.log", t0.Add(time.Duration(i)*time.Minute).Format("20060102T150405.000Z"), pid)
	}
	var want []string
	write := func(n string, keep bool) {
		if err := os.WriteFile(filepath.Join(logs, n), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if keep {
			want = append(want, n)
		}
	}
	write(name(0, alive), true) // old, but its run is still running
	write(name(1, dead), false) // old and exited, moved aside too
	write(name(1, dead)+".1", false)
	write(name(2, dead)+".1", false) // only moved aside
	write("notes.txt", true)
	for i := range keepLogs {
		write(name(10+i, dead), true) // the newest, exited
	}

	path, err := runLog(repo, piCmd, t0.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Dir(path) != logs || slices.Contains(want, filepath.Base(path)) {
		t.Fatalf("runLog = %s, want a new file in %s", path, logs)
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
	second, err := runLog(repo, claudeBinName, t0.Add(time.Hour))
	if err != nil || second == path {
		t.Fatalf("a second run at once logs to %s (%v), the first's %s", second, err, path)
	}
}
