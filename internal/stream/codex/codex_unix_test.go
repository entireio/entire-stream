//go:build unix

package codex

import (
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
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
// a Ctrl-C then frees the terminal at once without closing the session
// mid-turn. A background stream takes it over, on the same stream, streams
// the rest of the turn once Codex writes it, and only then closes it.
func TestCodexCtrlCDuringTheDrainHandsOff(t *testing.T) {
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
	streamtest.WaitFor(t, "the drain notice", func() bool { return strings.Contains(term.String(), "Ctrl-C hands this over") })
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
	m := regexp.MustCompile(`handed codex:` + e.id + ` over to a background stream \(pid (\d+)\)`).FindStringSubmatch(term.String())
	if m == nil {
		t.Fatalf("summary does not tell of the background stream:\n%s", term.String())
	}
	pid, _ := strconv.Atoi(m[1])                                 //nolint:errcheck // the pattern took digits
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) }) //nolint:errcheck // it should have exited
	if strings.Contains(term.String(), ": open (the next run") {
		t.Errorf("summary reports the session left open:\n%s", term.String())
	}
	if got := e.in.Stored(e.id); slices.Contains(got, streamtest.KindClose) {
		t.Fatalf("closed mid-turn: stored %v", got)
	}
	before := len(e.in.Stored(e.id))

	files, err := filepath.Glob(filepath.Join(e.home, "sessions", "*", "*", "*", "rollout-*-"+e.id+".jsonl"))
	if err != nil || len(files) != 1 {
		t.Fatalf("the session's rollout: %v, %v", files, err)
	}
	rest := `{"timestamp":"2030-01-02T03:05:10.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t9","item":{"type":"AgentMessage","id":"m9","content":[{"type":"Text","text":"Done in the background."}]}}}` + "\n" +
		`{"timestamp":"2030-01-02T03:05:11.000Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"t9"}}` + "\n"
	f, err := os.OpenFile(files[0], os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(rest); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	streamtest.WaitFor(t, "the background stream to close the session", func() bool {
		got := e.in.Stored(e.id)
		return len(got) > 0 && got[len(got)-1] == streamtest.KindClose
	})
	if got := e.in.Stored(e.id); len(got) < before+2 {
		t.Fatalf("stored %v (%d before the hand-off), want the rest of the turn, then the close", got, before)
	}
	if streams := e.in.StreamIDs(e.id); len(streams) != 1 {
		t.Fatalf("streams %v, want the one stream resumed", streams)
	}
	// Its last words, in the session's log (as a child of this test it is
	// never reaped, so its pid stays taken).
	streamtest.WaitFor(t, "the background stream's summary", func() bool {
		return strings.Contains(streamtest.StatusLogs(t, e.repo), "streamed codex:"+e.id+": ") &&
			strings.Contains(streamtest.StatusLogs(t, e.repo), "background stream (pid "+m[1]+"): following")
	})
}
