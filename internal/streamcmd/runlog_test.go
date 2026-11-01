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

	if _, err := runLog(repo, claudeBinName, time.Now()); err != nil {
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
