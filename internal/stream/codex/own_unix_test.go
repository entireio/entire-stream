//go:build unix

package codex

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// ownCodexID is the session the fake Codex window runs.
const ownCodexID = "01a239cd-3d85-76c0-846c-dfa6f7fa7fc1"

// ownCodexEnv is ownCodexEnvOf a terminal codex's session.
func ownCodexEnv(t *testing.T) (string, *streamtest.Ingest) {
	t.Helper()
	return ownCodexEnvOf(t, codexTUIMeta)
}

// ownCodexEnvOf is a checkout with Codex session ownCodexID saved in it,
// started by origin (its originator and source), an ingest, and Codex's
// markers set as in the commands Codex runs.
func ownCodexEnvOf(t *testing.T, origin string) (string, *streamtest.Ingest) {
	t.Helper()
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	in, api := streamtest.NewIngest(t)
	home := filepath.Join(t.TempDir(), "home")
	streamtest.LiveEnv(t, dir, "", api, home)
	streamtest.OptIn(t, dir)
	streamtest.ViaLogin(t) // an agent's own session takes no target override
	days := filepath.Join(home, "codex-home", "sessions", "2030", "01", "02")
	if err := os.MkdirAll(days, 0o700); err != nil {
		t.Fatal(err)
	}
	rollout := filepath.Join(days, "rollout-2030-01-02T03-04-05-"+ownCodexID+".jsonl")
	meta := `{"timestamp":"2030-01-02T03:04:05.000Z","type":"session_meta","payload":{"id":"` + ownCodexID + `","cwd":"` + repo + `",` + origin + `}}` + "\n"
	if err := os.WriteFile(rollout, []byte(meta+rolloutTurn), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(mainEnv, "1")
	t.Setenv(codexThreadEnv, ownCodexID)
	return repo, in
}

// runAsCodex runs `entire stream codex` in repo as Codex's shell
// tool does: not under the window (Codex runs its commands under its
// app-server). It returns the output and the error.
func runAsCodex(t *testing.T, repo string) (string, error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], codexCmd)
	cmd.Dir = repo
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	return out.String(), err
}

// Codex, asked to stream its session, runs `entire stream codex`: the
// session is streamed from its start, and closing the Codex window working
// in its folder closes it.
func TestCodexRunByCodexStreamsItsOwnSession(t *testing.T) {
	repo, in := ownCodexEnv(t)
	window := runningCodex(t, codexLink(t), repo)
	out, err := runAsCodex(t, repo)
	if err != nil || !strings.Contains(out, "/stream-approvals/") {
		t.Fatalf("err = %v, printed %q", err, out)
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("logs:\n%s", streamtest.StatusLogs(t, repo))
		}
	})
	streamtest.WaitFor(t, "the session so far", func() bool { return len(in.Events(ownCodexID)) >= 2 })
	if got := in.Stored(ownCodexID); got[len(got)-1] == streamtest.KindClose {
		t.Fatalf("closed while the window is open: %v", got)
	}
	_ = syscall.Kill(window, syscall.SIGKILL) //nolint:errcheck // it runs
	streamtest.WaitFor(t, "the session's close", func() bool {
		got := in.Stored(ownCodexID)
		return len(got) > 0 && got[len(got)-1] == streamtest.KindClose
	})
	streamtest.WaitFor(t, "the background run to end", func() bool {
		_, streamed := agentrun.StreamedBy(repo, ownCodexID)
		return !streamed
	})
}

// Inside Codex's sandbox (no network), it says to run it outside.
func TestCodexRunByCodexInTheSandboxIsRefused(t *testing.T) {
	repo, in := ownCodexEnv(t)
	t.Setenv(codexSandboxEnv, "seatbelt")
	runningCodex(t, codexLink(t), repo)
	out, err := runAsCodex(t, repo)
	if err == nil || !strings.Contains(out, "outside Codex's sandbox") {
		t.Fatalf("err = %v, printed %q", err, out)
	}
	if ids := in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}

// With two Codex windows in the session's folder, nothing tells which
// runs it: refused, saying what to do.
func TestCodexRunByCodexWithTwoWindowsIsRefused(t *testing.T) {
	repo, in := ownCodexEnv(t)
	link := codexLink(t)
	runningCodex(t, link, repo)
	runningCodex(t, link, repo)
	out, err := runAsCodex(t, repo)
	if err == nil || !strings.Contains(out, "2 Codex windows are open in") {
		t.Fatalf("err = %v, printed %q", err, out)
	}
	if ids := in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}

// A thread ID naming no saved session is refused before anything starts.
func TestCodexRunByCodexForAnUnknownSession(t *testing.T) {
	repo, in := ownCodexEnv(t)
	t.Setenv(codexThreadEnv, "01a239cd-3d85-76c0-846c-000000000000")
	runningCodex(t, codexLink(t), repo)
	out, err := runAsCodex(t, repo)
	if err == nil || !strings.Contains(out, "the Codex session to stream") {
		t.Fatalf("err = %v, printed %q", err, out)
	}
	if ids := in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}

// A session the IDE extension started runs through the same shared
// app-server, so a terminal codex open in its folder isn't its window:
// refused, rather than closed when that unrelated window quits.
func TestCodexRunForAnIDESessionIsRefused(t *testing.T) {
	repo, in := ownCodexEnvOf(t, `"originator":"codex_vscode","source":"vscode"`)
	runningCodex(t, codexLink(t), repo)
	out, err := runAsCodex(t, repo)
	if err == nil || !strings.Contains(out, "isn't a terminal codex's") {
		t.Fatalf("err = %v, printed %q", err, out)
	}
	if ids := in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}

// The rest of a stream's life: asked twice it says so; a SIGTERM stops the
// background run and leaves the stream open; asked again it resumes that
// stream; quitting the window then closes it.
func TestCodexRunByCodexTwiceSignalledAndResumed(t *testing.T) {
	repo, in := ownCodexEnv(t)
	window := runningCodex(t, codexLink(t), repo)
	if out, err := runAsCodex(t, repo); err != nil || !strings.Contains(out, "/stream-approvals/") {
		t.Fatalf("first: err = %v, printed %q", err, out)
	}
	streamtest.WaitFor(t, "the session so far", func() bool { return len(in.Events(ownCodexID)) >= 2 })
	if out, err := runAsCodex(t, repo); err != nil || !strings.HasPrefix(out, "A stream worker already holds this Codex session ("+ownCodexID+")") {
		t.Fatalf("twice: err = %v, printed %q", err, out)
	}
	h, ok := agentrun.StreamedBy(repo, ownCodexID)
	if !ok {
		t.Fatal("no background run holds the session")
	}
	if err := syscall.Kill(h.PID, syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	streamtest.WaitFor(t, "the background run to stop", func() bool {
		_, streamed := agentrun.StreamedBy(repo, ownCodexID)
		return !streamed
	})
	if got := in.Stored(ownCodexID); got[len(got)-1] == streamtest.KindClose {
		t.Fatalf("the signal closed the stream: %v", got)
	}
	const following = "which asked; it closes when that process exits"
	previous := strings.Count(streamtest.StatusLogs(t, repo), following)
	if out, err := runAsCodex(t, repo); err != nil || !strings.Contains(out, "/stream-approvals/") {
		t.Fatalf("again: err = %v, printed %q", err, out)
	}
	streamtest.WaitFor(t, "the resumed worker to follow the session", func() bool {
		return strings.Count(streamtest.StatusLogs(t, repo), following) > previous
	})
	_ = syscall.Kill(window, syscall.SIGKILL) //nolint:errcheck // it runs
	streamtest.WaitFor(t, "the session's close", func() bool {
		got := in.Stored(ownCodexID)
		return len(got) > 0 && got[len(got)-1] == streamtest.KindClose
	})
	if ids := slices.Compact(in.StreamIDs(ownCodexID)); len(ids) != 1 {
		t.Fatalf("streams %v, want the one resumed", ids)
	}
	streamtest.WaitFor(t, "the background run to end", func() bool {
		_, streamed := agentrun.StreamedBy(repo, ownCodexID)
		return !streamed
	})
}

// The background run's path taken directly, ENTIRE_STREAM_OWN set by hand
// (as a prompt injection could have the agent do), is refused in a clone
// that didn't opt in, and nothing streams.
func TestCodexHandOffSetByHandInACloneThatDidntOptIn(t *testing.T) {
	repo, in := ownCodexEnv(t)
	if out, err := exec.CommandContext(t.Context(), "git", "-C", repo, "config", "--local", "--unset", agentrun.OptInKey).CombinedOutput(); err != nil {
		t.Fatalf("unset: %v\n%s", err, out)
	}
	t.Setenv("ENTIRE_STREAM_OWN", handOffOfThisProcess(t)+ownCodexID)
	out, err := runAsCodex(t, repo)
	if err == nil || !strings.Contains(out, "only in a clone you opted in") {
		t.Fatalf("err = %v, printed %q", err, out)
	}
	if ids := in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}

// handOffOfThisProcess is "<pid>:<start>:" of this process, the start of a
// hand-off naming it as the agent's window.
func handOffOfThisProcess(t *testing.T) string {
	t.Helper()
	started, err := agentrun.ProcessStart(t.Context(), os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	return strconv.Itoa(os.Getpid()) + ":" + strconv.FormatInt(started, 10) + ":"
}
