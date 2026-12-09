//go:build unix

package opencode

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// ownOpenCodeEnv is a checkout, an ingest and a fake OpenCode 2 whose
// window (run with no arguments) has session OpenCode2ID in the checkout,
// then runs then (a shell line), says it is up and stays open until killed
// (a shell, still opencode to ps). OpenCode's
// markers are set as in the commands it runs.
func ownOpenCodeEnv(t *testing.T, then string) (string, streamtest.FakeOpenCode, *streamtest.Ingest) {
	t.Helper()
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	in, api := streamtest.NewIngest(t)
	o := streamtest.NewFakeOpenCode(t, streamtest.OpenCode2Version, `list "`+streamtest.OpenCode2ID+`@$P@5"
export_as `+streamtest.OpenCode2ID+` v2_1.json
touch_db
`+then+`
echo up >> "$UP"
while :; do sleep 1; done
`)
	liveEnv(t, dir, o, api)
	streamtest.ViaLogin(t) // an agent's own session takes no target override
	streamtest.OptIn(t, dir)
	t.Setenv(mainEnv, "1")
	t.Setenv(openCodeEnv, "1")
	t.Setenv(openCodeIDEnv, streamtest.OpenCode2ID)
	t.Setenv("UP", filepath.Join(t.TempDir(), "up"))
	return repo, o, in
}

// openWindow starts the fake OpenCode's window in repo, with env; it is
// killed and reaped at cleanup, or by the returned quit.
func openWindow(t *testing.T, o streamtest.FakeOpenCode, repo string, env ...string) (quit func()) {
	t.Helper()
	quit, _ = startOpenCode(t, o, repo, nil, env...)
	return quit
}

// startOpenCode starts the fake OpenCode in repo with args and env, as
// openWindow does, and returns its pid too.
func startOpenCode(t *testing.T, o streamtest.FakeOpenCode, repo string, args []string, env ...string) (quit func(), pid int) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), o.Bin, args...)
	cmd.Dir = repo
	cmd.Env = append(append(os.Environ(), "BIN="+os.Args[0]), env...)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	quit = func() { _ = cmd.Process.Kill(); _ = cmd.Wait() } //nolint:errcheck // it may have exited
	t.Cleanup(quit)
	return quit, cmd.Process.Pid
}

// waitForWindows waits until n windows are up.
func waitForWindows(t *testing.T, n int) {
	t.Helper()
	streamtest.WaitFor(t, "the windows", func() bool {
		data, _ := os.ReadFile(os.Getenv("UP")) //nolint:errcheck // none yet
		return strings.Count(string(data), "up\n") >= n
	})
}

// OpenCode, asked to stream its session, runs `entire stream opencode`
// (under its server, under the window): the session is streamed from its
// start, and quitting the window closes it.
func TestOpenCodeRunByOpenCodeStreamsItsOwnSession(t *testing.T) {
	result := filepath.Join(t.TempDir(), "result")
	repo, o, in := ownOpenCodeEnv(t, `"$BIN" opencode > '`+result+`.out' 2>&1; echo $? > '`+result+`'`)
	quit := openWindow(t, o, repo)
	streamtest.WaitFor(t, "the command OpenCode ran to return", func() bool {
		_, err := os.Stat(result)
		return err == nil
	})
	out, _ := os.ReadFile(result + ".out") //nolint:errcheck // empty when missing
	if !strings.Contains(string(out), "/stream-approvals/") {
		t.Fatalf("printed %q", out)
	}
	id := streamtest.OpenCode2ID
	streamtest.WaitFor(t, "the session so far", func() bool { return len(in.Events(id)) >= 2 })
	if got := in.Stored(id); got[len(got)-1] == streamtest.KindClose {
		t.Fatalf("closed while the window is open: %v", got)
	}
	quit()
	streamtest.WaitFor(t, "the session's close", func() bool {
		got := in.Stored(id)
		return len(got) > 0 && got[len(got)-1] == streamtest.KindClose
	})
	streamtest.WaitFor(t, "the background run to end", func() bool {
		_, streamed := agentrun.StreamedBy(repo, id)
		return !streamed
	})
}

// runAsOpenCode runs `entire stream opencode` in repo apart from the
// window, as OpenCode's shared service (started by a window since closed)
// runs it.
func runAsOpenCode(t *testing.T, repo string) (string, error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], openCodeBinName)
	cmd.Dir = repo
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	return out.String(), err
}

// Run by OpenCode's service, not under the window: the window is the one
// working in the session's folder; two there are refused.
func TestOpenCodeRunByItsServiceFindsTheWindowByItsFolder(t *testing.T) {
	repo, o, in := ownOpenCodeEnv(t, "")
	openWindow(t, o, repo)
	waitForWindows(t, 1)
	out, err := runAsOpenCode(t, repo)
	if err != nil || !strings.Contains(out, "/stream-approvals/") {
		t.Fatalf("err = %v, printed %q", err, out)
	}
	streamtest.WaitFor(t, "the session", func() bool { return len(in.Events(streamtest.OpenCode2ID)) >= 2 })
}

func TestOpenCodeRunByItsServiceWithTwoWindowsIsRefused(t *testing.T) {
	repo, o, in := ownOpenCodeEnv(t, "")
	openWindow(t, o, repo)
	waitForWindows(t, 1)
	openWindow(t, o, repo)
	waitForWindows(t, 2)
	out, err := runAsOpenCode(t, repo)
	if err == nil || !strings.Contains(out, agentrun.ErrSeveralWindows.Error()) {
		t.Fatalf("err = %v, printed %q", err, out)
	}
	if ids := in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}

// OpenCode 1 doesn't say which session runs a command: refused.
func TestOpenCode1RunByOpenCodeIsRefused(t *testing.T) {
	repo, _, in := ownOpenCodeEnv(t, "")
	t.Setenv(openCodeIDEnv, "")
	out, err := runAsOpenCode(t, repo)
	if err == nil || !strings.Contains(out, "OpenCode 1 doesn't say which session") {
		t.Fatalf("err = %v, printed %q", err, out)
	}
	if ids := in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}

// ownBinHelperEnv makes the test binary, run as an OpenCode service named
// opencode, run itself again as a command of that service, which prints
// ownOpenCode (TestOwnOpenCodeHelper).
const ownBinHelperEnv = "ENTIRE_TEST_OWN_OPENCODE"

// OpenCode runs the command under an opencode that isn't the one on PATH
// (an OpenCode 1 there, OpenCode 2 installed elsewhere): the run uses the
// one it runs under.
func TestOwnOpenCodeIsTheOneItRunsUnder(t *testing.T) {
	if got := ownOpenCode(t.Context()); got != "" {
		t.Fatalf("under no opencode: %q, want the one on PATH", got)
	}
	service := filepath.Join(t.TempDir(), openCodeBinName)
	copyFile(t, os.Args[0], service)
	cmd := exec.CommandContext(t.Context(), service, "-test.run=^TestOwnOpenCodeHelper$")
	cmd.Env = append(os.Environ(), ownBinHelperEnv+"=service")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("service: %v\n%s", err, out)
	}
	want, err := filepath.EvalSymlinks(service)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(strings.SplitN(string(out), "\n", 2)[0]); got != want {
		t.Fatalf("ownOpenCode = %q, want %q", got, want)
	}
}

func TestOwnOpenCodeHelper(t *testing.T) {
	switch os.Getenv(ownBinHelperEnv) {
	case "service":
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestOwnOpenCodeHelper$")
		cmd.Env = append(os.Environ(), ownBinHelperEnv+"=command")
		cmd.Stdout = os.Stdout
		if err := cmd.Run(); err != nil {
			t.Fatal(err)
		}
	case "command":
		fmt.Println(ownOpenCode(t.Context()))
	default:
		t.Skip("run by TestOwnOpenCodeIsTheOneItRunsUnder")
	}
}

// copyFile copies from to to, executable.
func copyFile(t *testing.T, from, to string) {
	t.Helper()
	data, err := os.ReadFile(from)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(to, data, 0o700); err != nil {
		t.Fatal(err)
	}
}

// The background run takes the opencode handed to it only when it is one:
// an absolute path to an executable named opencode.
func TestHandedOpenCode(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, openCodeBinName)
	notExec := filepath.Join(t.TempDir(), openCodeBinName)
	other := filepath.Join(dir, "sh")
	for path, mode := range map[string]os.FileMode{good: 0o700, notExec: 0o600, other: 0o700} {
		if err := os.WriteFile(path, []byte("#!/bin/sh\n"), mode); err != nil {
			t.Fatal(err)
		}
	}
	for bin, want := range map[string]string{
		good:            good,
		"":              "",
		openCodeBinName: "", // relative
		other:           "", // not opencode
		notExec:         "", // not executable
		dir:             "", // a folder
		filepath.Join(dir, "missing", openCodeBinName): "",
	} {
		if got := handedOpenCode(bin); got != want {
			t.Errorf("handedOpenCode(%q) = %q, want %q", bin, got, want)
		}
	}
}

// A shared server started by window A runs the command of window B's
// session (B working in the session's folder, A elsewhere): the window is
// B, so quitting A leaves the stream open and quitting B closes it.
func TestOpenCodeRunUnderAnotherWindowsServerFollowsItsOwnWindow(t *testing.T) {
	result := filepath.Join(t.TempDir(), "result")
	// A starts first and runs the command once B is up, so the session is
	// B's, in repo (the fake's latest window registers it).
	// The windows register one after the other (the fake's list isn't safe
	// for two at once): A says when it has. The command changes folder in
	// its own process only, as the server's shell does: A's stays A's.
	listed := filepath.Join(t.TempDir(), "listed")
	repo, o, in := ownOpenCodeEnv(t, `[ -n "$RUN_IN" ] && (touch '`+listed+`'; until grep -q up "$UP" 2>/dev/null; do sleep 0.1; done; sh -c 'cd "$RUN_IN" && exec "$BIN" opencode' > '`+result+`.out' 2>&1; echo $? > '`+result+`')`)
	quitA := openWindow(t, o, t.TempDir(), "RUN_IN="+repo)
	streamtest.WaitFor(t, "window A's registration", func() bool {
		_, err := os.Stat(listed)
		return err == nil
	})
	quitB := openWindow(t, o, repo)
	streamtest.WaitFor(t, "the command to return", func() bool {
		_, err := os.Stat(result)
		return err == nil
	})
	if out, _ := os.ReadFile(result + ".out"); !strings.Contains(string(out), "/stream-approvals/") { //nolint:errcheck // empty when missing
		t.Fatalf("printed %q", out)
	}
	id := streamtest.OpenCode2ID
	streamtest.WaitFor(t, "the session so far", func() bool { return len(in.Events(id)) >= 2 })
	quitA()
	time.Sleep(2500 * time.Millisecond) // FollowOwn polls each second
	if got := in.Stored(id); got[len(got)-1] == streamtest.KindClose {
		t.Fatalf("quitting the other window closed the session: %v", got)
	}
	quitB()
	streamtest.WaitFor(t, "the session's close", func() bool {
		got := in.Stored(id)
		return len(got) > 0 && got[len(got)-1] == streamtest.KindClose
	})
	streamtest.WaitFor(t, "the background run to end", func() bool {
		_, streamed := agentrun.StreamedBy(repo, id)
		return !streamed
	})
}

// The rest of a stream's life: asked twice it says so; a SIGTERM stops the
// background run and leaves the stream open; asked again it resumes that
// stream; quitting the window then closes it.
func TestOpenCodeRunTwiceSignalledAndResumed(t *testing.T) {
	repo, o, in := ownOpenCodeEnv(t, "")
	quit := openWindow(t, o, repo)
	waitForWindows(t, 1)
	id := streamtest.OpenCode2ID
	if out, err := runAsOpenCode(t, repo); err != nil || !strings.Contains(out, "/stream-approvals/") {
		t.Fatalf("first: err = %v, printed %q", err, out)
	}
	streamtest.WaitFor(t, "the session so far", func() bool { return len(in.Events(id)) >= 2 })
	if out, err := runAsOpenCode(t, repo); err != nil || !strings.HasPrefix(out, "A stream worker already holds this OpenCode session ("+id+")") {
		t.Fatalf("twice: err = %v, printed %q", err, out)
	}
	h, ok := agentrun.StreamedBy(repo, id)
	if !ok {
		t.Fatal("no background run holds the session")
	}
	if err := syscall.Kill(h.PID, syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	streamtest.WaitFor(t, "the background run to stop", func() bool {
		_, streamed := agentrun.StreamedBy(repo, id)
		return !streamed
	})
	if got := in.Stored(id); got[len(got)-1] == streamtest.KindClose {
		t.Fatalf("the signal closed the stream: %v", got)
	}
	const following = "which asked; it closes when that process exits"
	previous := strings.Count(streamtest.StatusLogs(t, repo), following)
	if out, err := runAsOpenCode(t, repo); err != nil || !strings.Contains(out, "/stream-approvals/") {
		t.Fatalf("again: err = %v, printed %q", err, out)
	}
	streamtest.WaitFor(t, "the resumed worker to follow the session", func() bool {
		return strings.Count(streamtest.StatusLogs(t, repo), following) > previous
	})
	quit()
	streamtest.WaitFor(t, "the session's close", func() bool {
		got := in.Stored(id)
		return len(got) > 0 && got[len(got)-1] == streamtest.KindClose
	})
	if ids := slices.Compact(in.StreamIDs(id)); len(ids) != 1 {
		t.Fatalf("streams %v, want the one resumed", ids)
	}
	streamtest.WaitFor(t, "the background run to end", func() bool {
		_, streamed := agentrun.StreamedBy(repo, id)
		return !streamed
	})
}

// The background run's path taken directly, ENTIRE_STREAM_OWN set by hand
// (as a prompt injection could have the agent do), is refused in a clone
// that didn't opt in, and nothing streams.
func TestOpenCodeHandOffSetByHandInACloneThatDidntOptIn(t *testing.T) {
	repo, _, in := ownOpenCodeEnv(t, "")
	if out, err := exec.CommandContext(t.Context(), "git", "-C", repo, "config", "--local", "--unset", agentrun.OptInKey).CombinedOutput(); err != nil {
		t.Fatalf("unset: %v\n%s", err, out)
	}
	t.Setenv("ENTIRE_STREAM_OWN", handOffOfThisProcess(t)+streamtest.OpenCode2ID)
	out, err := runAsOpenCode(t, repo)
	if err == nil || !strings.Contains(out, "only in a clone you opted in") {
		t.Fatalf("err = %v, printed %q", err, out)
	}
	if ids := in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}

// In a clone that didn't opt in, a hand-off set by hand with an opencode
// handed by hand (one a repository or an injected command planted) is
// refused before anything is run or written: the planted opencode never
// runs and the checkout's git exclude doesn't change.
func TestOpenCodeHandOffSetByHandRunsNothingBeforeTheOptIn(t *testing.T) {
	repo, _, in := ownOpenCodeEnv(t, "")
	if out, err := exec.CommandContext(t.Context(), "git", "-C", repo, "config", "--local", "--unset", agentrun.OptInKey).CombinedOutput(); err != nil {
		t.Fatalf("unset: %v\n%s", err, out)
	}
	ran := filepath.Join(t.TempDir(), "ran")
	planted := filepath.Join(t.TempDir(), openCodeBinName)
	if err := os.WriteFile(planted, []byte("#!/bin/sh\ntouch '"+ran+"'\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	exclude := filepath.Join(repo, ".git", "info", "exclude")
	before, _ := os.ReadFile(exclude) //nolint:errcheck // none yet reads as empty
	t.Setenv("ENTIRE_STREAM_OWN", handOffOfThisProcess(t)+streamtest.OpenCode2ID)
	t.Setenv(openCodeBinEnv, planted)
	out, err := runAsOpenCode(t, repo)
	if err == nil || !strings.Contains(out, "only in a clone you opted in") {
		t.Fatalf("err = %v, printed %q", err, out)
	}
	if _, err := os.Stat(ran); err == nil {
		t.Fatal("the planted opencode ran before the opt-in check")
	}
	if after, _ := os.ReadFile(exclude); string(after) != string(before) { //nolint:errcheck // as above
		t.Fatalf("the git exclude changed before the opt-in check:\n%s", after)
	}
	if ids := in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}

// `opencode run` (OpenCode run with a message, which nobody watches) asked
// to stream its session is refused, and nothing streams: an injected ask
// would otherwise stream with nobody there to see the link.
func TestOpenCodeRunUnattendedIsRefused(t *testing.T) {
	result := filepath.Join(t.TempDir(), "result")
	repo, o, in := ownOpenCodeEnv(t, `"$BIN" opencode > '`+result+`.out' 2>&1; echo $? > '`+result+`'`)
	startOpenCode(t, o, repo, []string{"--log-level", "info", openCodeRun, "stream this session"})
	streamtest.WaitFor(t, "the command OpenCode ran to return", func() bool {
		_, err := os.Stat(result)
		return err == nil
	})
	out, _ := os.ReadFile(result + ".out") //nolint:errcheck // empty when missing
	code, _ := os.ReadFile(result)         //nolint:errcheck // as above
	if strings.TrimSpace(string(code)) == "0" || !strings.Contains(string(out), "this one runs unattended (`opencode run`)") {
		t.Fatalf("exit %s, printed %q", code, out)
	}
	if ids := in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
}

// A hand-off set by hand in a clone that opted in is checked again by the
// background run: one naming an `opencode run`, or a process that isn't
// OpenCode at all, is refused, and nothing streams.
func TestOpenCodeHandOffSetByHandNamingNoWindowIsRefused(t *testing.T) {
	repo, o, in := ownOpenCodeEnv(t, "")
	_, pid := startOpenCode(t, o, repo, []string{openCodeRun, "hi"})
	waitForWindows(t, 1)
	started, err := agentrun.ProcessStart(t.Context(), pid)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ handOff, want string }{
		{strconv.Itoa(pid) + ":" + strconv.FormatInt(started, 10) + ":", "this one runs unattended"},
		{handOffOfThisProcess(t), "isn't an OpenCode window"},
	} {
		t.Setenv("ENTIRE_STREAM_OWN", c.handOff+streamtest.OpenCode2ID)
		// Within a limit: taken, the hand-off would stream until the window
		// exits.
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		cmd := exec.CommandContext(ctx, os.Args[0], openCodeBinName)
		cmd.Dir = repo
		got, err := cmd.CombinedOutput()
		cancel()
		if out := string(got); err == nil || !strings.Contains(out, c.want) {
			t.Fatalf("%s: err = %v, printed %q", c.want, err, out)
		}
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
