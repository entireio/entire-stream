//go:build unix

package codex

import (
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	agent "github.com/entireio/entire-stream/internal/codex"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// Unix only: otherCodex and codexTUI are (proc_unix.go).

// Another interactive codex running in the launch folder (a real process,
// not this run's): the new session can't be told from its sessions, so
// nothing streams and the summary says why. Codex's own app-server and this
// run's codex don't count.
func TestCodexBesideAnotherCodexInTheFolder(t *testing.T) {
	e := newCodexEnv(t, `start
add "$TURN"
sleep 0.5
exit 0
`)
	t.Setenv("TURN", e.turnFile(t, 1, "hi"))
	link := codexLink(t)
	other := runningCodex(t, link, e.repo)
	// One this process started is this run's own: not another.
	mine := exec.CommandContext(t.Context(), link, "30")
	mine.Dir = e.repo
	mine.Env = append(os.Environ(), sleepEnv+"=1")
	if err := mine.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mine.Process.Kill(); _ = mine.Wait() }) //nolint:errcheck // it may have exited
	if pids, err := otherCodex(e.repo); err != nil || !slices.Equal(pids, []int{other}) {
		t.Fatalf("otherCodex = %v, %v; want [%d] (not this process's %d)", pids, err, other, mine.Process.Pid)
	}
	if pids, err := otherCodex(t.TempDir()); err != nil || len(pids) != 0 {
		t.Fatalf("otherCodex of another folder = %v, %v", pids, err)
	}
	var term streamtest.SyncBuffer
	if err := run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if ids := e.in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
	if !strings.Contains(term.String(), agent.NotStreaming+": "+e.id+" appeared in") || !strings.Contains(term.String(), "process "+strconv.Itoa(other)) {
		t.Fatalf("the summary does not say why:\n%s", term.String())
	}
}

// codexLink is a program named codex that sleeps: a link to this test
// binary, which sleeps when sleepEnv is set (TestMain). Not a link to
// sleep(1): a multi-call coreutils (uutils, on newer Ubuntu) exits when
// called by another name.
func codexLink(t *testing.T) string {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(t.TempDir(), codexCmd)
	if err := os.Symlink(self, link); err != nil {
		t.Fatal(err)
	}
	return link
}

// runningCodex starts link (codexLink) in dir, detached from this test's
// process tree as another terminal's codex is, and returns its process ID;
// it is killed at cleanup.
func runningCodex(t *testing.T, link, dir string) int {
	t.Helper()
	// The shell exits at once, so the process isn't this test's descendant.
	out, err := exec.CommandContext(t.Context(), "sh", "-c", `cd "$1" || exit 1; `+sleepEnv+`=1 "$2" 30 </dev/null >/dev/null 2>&1 & echo $!`, "sh", dir, link).Output()
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) }) //nolint:errcheck // it may have exited
	// Until the forked shell execs it, ps names the shell, not codex.
	streamtest.WaitFor(t, "the other codex to start", func() bool {
		out, err := exec.CommandContext(t.Context(), "ps", "-o", "args=", "-p", strconv.Itoa(pid)).Output()
		return err == nil && strings.HasPrefix(strings.TrimSpace(string(out)), link)
	})
	return pid
}

// codexTUI tells an interactive codex by its arguments.
func TestCodexTUI(t *testing.T) {
	t.Parallel()
	for args, want := range map[string]bool{
		codexCmd:                           true,
		"/opt/bin/codex -m o3 fix it":      true,
		"codex resume 01a17007":            true,
		"codex -- exec":                    true,
		"codex app-server daemon start":    false,
		"/usr/local/bin/codex exec hi":     false,
		"codex -c a=1 mcp-server":          true, // not a known subcommand
		"codex mcp list":                   false,
		"node /usr/local/bin/codex resume": false, // the npm wrapper: its child is the codex
		"codexx":                           false,
	} {
		if got := codexTUI(args); got != want {
			t.Errorf("codexTUI(%q) = %v, want %v", args, got, want)
		}
	}
}

// codex quit while a turn ran (Codex goes on with it in the background):
// the terminal hears the stream waits for the turn, and a Ctrl-C then
// closes the session at once, without the rest of the turn, instead of
// leaving it open (shown live with nothing following it).
func TestCodexCtrlCDuringTheDrainClosesTheSession(t *testing.T) {
	ch := make(chan os.Signal, 4) // keeps a SIGINT Launch doesn't take from killing the test
	signal.Notify(ch, syscall.SIGINT)
	t.Cleanup(func() { signal.Stop(ch) })
	e := newCodexEnv(t, `sleep 0.3
start
add "$TURN"
printf '%s\n' '{"timestamp":"2030-01-02T03:04:11.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t9"}}' >> "$FILE"
sleep 0.3
exit 0
`)
	t.Setenv("TURN", e.turnFile(t, 1, "hi"))
	var term streamtest.SyncBuffer
	done := make(chan error, 1)
	go func() {
		done <- run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term)
	}()
	deadline := time.Now().Add(15 * time.Second)
	for !strings.Contains(term.String(), "Ctrl-C ends the session now") {
		if time.Now().After(deadline) {
			t.Fatalf("no drain notice on the terminal:\n%s", term.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(agentrun.InterruptGrace) // sooner, it is taken for a press that quit codex
	sent := time.Now()
	if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("err = %v\n%s", err, term.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("entire stream codex did not return after the Ctrl-C\n%s", term.String())
	}
	if took := time.Since(sent); took > 3*time.Second {
		t.Errorf("returned %v after the Ctrl-C, want promptly", took)
	}
	e.assertClosed(t, term.String())
	if !strings.Contains(term.String(), "the stream is closed") {
		t.Errorf("summary does not say the stream is closed:\n%s", term.String())
	}
	if !strings.Contains(term.String(), "without the rest of the turn Codex still runs") {
		t.Errorf("the terminal is not told the rest of the turn isn't streamed:\n%s", term.String())
	}
}
