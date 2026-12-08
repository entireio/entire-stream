//go:build unix

package agentrun

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// testAgent is the agent the tests stream.
const testAgent = "Claude"

// ownHelperEnv makes the test binary the background run StreamOwn starts,
// doing what its value says (TestOwnHelper).
const ownHelperEnv = "ENTIRE_TEST_OWN_HELPER"

// streamOwnWith runs StreamOwn with the test binary as the background run
// in mode, and returns what it printed and its error.
func streamOwnWith(t *testing.T, mode string) (string, error) {
	t.Helper()
	t.Setenv(ownHelperEnv, mode)
	t.Setenv(claudeEnv, "1")                    // an agent marker: the background run must not get it
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret") // nor a credential
	t.Setenv("TEST_AGENT_HOME", "/agent-home")  // which the agent keeps
	old := selfExe
	selfExe = func() (string, error) { return os.Args[0], nil }
	t.Cleanup(func() { selfExe = old })
	var out strings.Builder
	err := StreamOwn(t.Context(), OwnConfig{
		Own:   Own{SessionID: "s1", AgentPID: os.Getpid()},
		Agent: testAgent, Program: claudeProgram,
		Args: []string{"-test.run=^TestOwnHelper$"},
		Repo: optedIn(t), Out: &out, Env: []string{"ENTIRE_TEST_OWN_EXTRA=x"}, Keep: []string{"TEST_AGENT_HOME"},
	})
	return out.String(), err
}

// optedIn is a clone whose agents may stream their own session: OptInKey
// set in its own git config.
func optedIn(t *testing.T) string {
	t.Helper()
	repo := t.TempDir()
	for _, args := range [][]string{{"init", "-q"}, {"config", "--local", OptInKey, gitTrue}} {
		if out, err := exec.CommandContext(t.Context(), "git", append([]string{"-C", repo}, args...)...).CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	return repo
}

// TestOwnHelper is the background run of streamOwnWith.
func TestOwnHelper(t *testing.T) {
	mode := os.Getenv(ownHelperEnv)
	if mode == "" {
		t.Skip("run by streamOwnWith")
	}
	own, ok, err := FollowingOwn()
	if !ok || err != nil || own.SessionID != "s1" {
		OwnReady("", fmt.Errorf("hand-off: %+v %v %w", own, ok, err))
		return
	}
	if os.Getenv(claudeEnv) != "" || os.Getenv(ownEnv) != "" || os.Getenv("AWS_SECRET_ACCESS_KEY") != "" {
		OwnReady("", errors.New("the agent's marker, the hand-off or a credential reached the background run"))
		return
	}
	if os.Getenv("TEST_AGENT_HOME") != "/agent-home" || os.Getenv("PATH") == "" || os.Getenv("HOME") == "" {
		OwnReady("", errors.New("the background run lacks what it keeps: the agent's home, PATH or HOME"))
		return
	}
	if os.Getenv("ENTIRE_TEST_OWN_EXTRA") != "x" {
		OwnReady("", errors.New("OwnConfig.Env didn't reach the background run"))
		return
	}
	switch mode {
	case "ok":
		OwnReady("live: session s1 at https://x/s", nil)
	case "error":
		OwnReady("", errors.New("session s1 is already being streamed by pid 7"))
	case "hang":
		// It, and a child it started (as entire or git would be), go on
		// touching their marks until killed.
		mark := os.Getenv("ENTIRE_TEST_OWN_MARK")
		child := exec.CommandContext(context.Background(), "sh", "-c", `while :; do touch "$1"; sleep 0.05; done`, "sh", mark+".child")
		_ = child.Start() //nolint:errcheck // the test sees its mark or not
		for {
			_ = os.WriteFile(mark, nil, 0o600) //nolint:errcheck // the test reads it
			time.Sleep(50 * time.Millisecond)
		}
	}
}

func TestStreamOwnReportsTheLink(t *testing.T) {
	out, err := streamOwnWith(t, "ok")
	if err != nil {
		t.Fatal(err)
	}
	want := regexp.MustCompile(`^Streaming this Claude session \(s1\) to Entire: live: session s1 at https://x/s\nIt closes when claude quits\. To stop streaming sooner: kill [0-9]+ \(asking again resumes it\)\.\n$`)
	if !want.MatchString(out) {
		t.Fatalf("printed %q, want %s", out, want)
	}
}

func TestStreamOwnReturnsTheRefusal(t *testing.T) {
	out, err := streamOwnWith(t, "error")
	if err == nil || err.Error() != "session s1 is already being streamed by pid 7" || out != "" {
		t.Fatalf("err = %v, printed %q", err, out)
	}
}

func TestStreamOwnStopsABackgroundRunThatDoesntReport(t *testing.T) {
	mark := filepath.Join(t.TempDir(), "mark")
	t.Setenv("ENTIRE_TEST_OWN_MARK", mark)
	old := ownReadyTimeout
	ownReadyTimeout = 200 * time.Millisecond
	t.Cleanup(func() { ownReadyTimeout = old })
	_, err := streamOwnWith(t, "hang")
	if err == nil || !strings.Contains(err.Error(), "didn't start: no word from it") {
		t.Fatalf("err = %v", err)
	}
	// Once killed, neither it nor the child it started touches its mark.
	for _, m := range []string{mark, mark + ".child"} {
		before := modTime(m)
		time.Sleep(300 * time.Millisecond)
		if after := modTime(m); !after.Equal(before) {
			t.Fatalf("%s still touched after the timeout's kill", filepath.Base(m))
		}
	}
}

// modTime is file's modification time, zero when it doesn't exist.
func modTime(file string) time.Time {
	info, err := os.Stat(file)
	if err != nil {
		return time.Time{}
	}
	return info.ModTime()
}

func TestFollowingOwn(t *testing.T) {
	for _, tc := range []struct {
		value string
		ok    bool
		err   bool
		want  Own
	}{
		{value: "42:1700000000:s1", ok: true, want: Own{SessionID: "s1", AgentPID: 42, Started: 1700000000}},
		{value: "42:1700000000:ses_a:b", ok: true, want: Own{SessionID: "ses_a:b", AgentPID: 42, Started: 1700000000}},
		{value: "42:s1", ok: true, err: true}, // no start
		{value: "0:1700000000:s1", ok: true, err: true},
		{value: "42:0:s1", ok: true, err: true},
		{value: "42:1700000000:", ok: true, err: true},
		{value: "junk", ok: true, err: true},
	} {
		t.Setenv(ownEnv, tc.value)
		own, ok, err := FollowingOwn()
		if ok != tc.ok || (err != nil) != tc.err || own != tc.want {
			t.Errorf("%q: %+v %v %v", tc.value, own, ok, err)
		}
		if _, set := os.LookupEnv(ownEnv); set {
			t.Errorf("%q: left %s set", tc.value, ownEnv)
		}
	}
	_ = os.Unsetenv(ownEnv) // t.Setenv restores it
	if _, ok, err := FollowingOwn(); ok || err != nil {
		t.Fatalf("no hand-off: ok %v, err %v", ok, err)
	}
}

func TestOwnEnvOf(t *testing.T) {
	got := ownEnvOf([]string{pathBin, claudeEnv + "=1", "AWS_SECRET_ACCESS_KEY=s", "GITHUB_TOKEN=t", ownEnv + "=1:s", "HOME=/h", "ENTIRE_CONTEXT=a", "LC_ALL=C", "XDG_DATA_HOME=/d", "CLAUDE_CONFIG_DIR=/c", "HTTPS_PROXY=p"}, []string{"CLAUDE_CONFIG_DIR"})
	if want := "PATH=/bin HOME=/h ENTIRE_CONTEXT=a LC_ALL=C XDG_DATA_HOME=/d CLAUDE_CONFIG_DIR=/c HTTPS_PROXY=p"; strings.Join(got, " ") != want {
		t.Fatalf("got %v, want %s", got, want)
	}
}

// In a clone that didn't opt in, an agent's ask to stream its session is
// refused before anything starts, even when the repository ships the
// agents' guide (a file anyone's commit can add): the opt-in is the clone's
// own git config only.
func TestStreamOwnRefusesACloneThatDidntOptIn(t *testing.T) {
	repo := optedIn(t)
	if out, err := exec.CommandContext(t.Context(), "git", "-C", repo, "config", "--local", "--unset", OptInKey).CombinedOutput(); err != nil {
		t.Fatalf("unset: %v\n%s", err, out)
	}
	if err := os.MkdirAll(filepath.Join(repo, ".entire"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, ".entire", "stream-guide.md"), []byte("guide"), 0o600); err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	err := StreamOwn(t.Context(), OwnConfig{Own: Own{SessionID: "s1", AgentPID: 1}, Agent: testAgent, Program: claudeProgram, Repo: repo, Out: &out})
	if err == nil || !strings.Contains(err.Error(), "only in a clone you opted in: run `entire stream init-agents` here") || out.Len() != 0 {
		t.Fatalf("err = %v, printed %q", err, out.String())
	}
}

func TestOptIn(t *testing.T) {
	repo := optedIn(t)
	ctx := t.Context()
	if changed, err := OptIn(ctx, repo, true); changed || err != nil || !OptedIn(ctx, repo) {
		t.Fatalf("opting in again: changed %v, err %v", changed, err)
	}
	if changed, err := OptIn(ctx, repo, false); !changed || err != nil || OptedIn(ctx, repo) {
		t.Fatalf("taking it back: changed %v, err %v, opted in %v", changed, err, OptedIn(ctx, repo))
	}
	if changed, err := OptIn(ctx, repo, false); changed || err != nil {
		t.Fatalf("taking it back again: changed %v, err %v", changed, err)
	}
	if OptedIn(ctx, t.TempDir()) {
		t.Fatal("a folder that isn't a clone is opted in")
	}
}

// followOwnUntil runs FollowOwn for agent pid (started then: 0 for when it
// did) running program, with still, and a follow that waits for end or its
// context, and reports which ended it.
func followOwnUntil(ctx context.Context, t *testing.T, pid int, started int64, program string, still func() bool) <-chan string {
	t.Helper()
	if started == 0 {
		var err error
		if started, err = ProcessStart(ctx, pid); err != nil {
			t.Fatal(err)
		}
	}
	status := NewStatus(io.Discard, testAgent, program, "")
	done := make(chan string, 1)
	go func() {
		_ = FollowOwn(ctx, Own{SessionID: "s1", AgentPID: pid, Started: started}, status, filepath.Join(t.TempDir(), "s1.log"), still, func(ctx context.Context, end <-chan struct{}) error { //nolint:errcheck // the follow says
			select {
			case <-end:
				done <- endedByEnd
			case <-ctx.Done():
				done <- "ctx"
			}
			return nil
		})
	}()
	return done
}

func TestFollowOwnEndsWhenTheAgentExits(t *testing.T) {
	script := filepath.Join(t.TempDir(), claudeProgram)
	if err := os.WriteFile(script, []byte("#!/bin/sh\nsleep 30\n:\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	agent := exec.CommandContext(t.Context(), script)
	if err := agent.Start(); err != nil {
		t.Fatal(err)
	}
	done := followOwnUntil(t.Context(), t, agent.Process.Pid, 0, claudeProgram, nil)
	select {
	case got := <-done:
		t.Fatalf("ended by %s while the agent runs", got)
	case <-time.After(1500 * time.Millisecond):
	}
	_ = agent.Process.Kill() //nolint:errcheck // it runs
	_ = agent.Wait()         //nolint:errcheck // killed: reaped, so it no longer reads as running
	select {
	case got := <-done:
		if got != endedByEnd {
			t.Fatalf("ended by %s, want end", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the agent's exit didn't end the follow")
	}
}

// A SIGTERM stops the background run at once, the stream left open (end
// not closed). It runs in a helper process: the signal must not reach the
// test binary.
func TestFollowOwnStopsOnSIGTERM(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestFollowOwnSignalHelper$")
	cmd.Env = append(os.Environ(), "ENTIRE_TEST_FOLLOW_SIGNAL=1")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	lines := bufio.NewScanner(stdout)
	if !lines.Scan() || lines.Text() != "following" {
		t.Fatalf("helper said %q", lines.Text())
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if !lines.Scan() || lines.Text() != "ended by ctx" {
		t.Fatalf("helper said %q, want ended by ctx", lines.Text())
	}
	_ = cmd.Wait() //nolint:errcheck // its output was the check
}

func TestFollowOwnSignalHelper(t *testing.T) {
	if os.Getenv("ENTIRE_TEST_FOLLOW_SIGNAL") != "1" {
		t.Skip("run by TestFollowOwnStopsOnSIGTERM")
	}
	done := followOwnUntil(context.Background(), t, os.Getppid(), 0, filepath.Base(os.Args[0]), nil) // the test binary, the helper's parent
	time.Sleep(200 * time.Millisecond)                                                               // FollowOwn's signal handler is in place
	fmt.Println("following")
	fmt.Println("ended by " + <-done)
}

func TestStreamOwnSaysASessionIsAlreadyStreaming(t *testing.T) {
	repo := optedIn(t)
	dir := filepath.Join(repo, StreamsDir)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	holder := fmt.Sprintf(`{"pid":%d,"holder":"entire stream claude (from Claude)","since":"2026-12-02T00:00:00Z"}`, os.Getpid())
	if err := os.WriteFile(filepath.Join(dir, "s1.lock"), []byte(holder), 0o600); err != nil {
		t.Fatal(err)
	}
	if h, ok := StreamedBy(repo, "s1"); !ok || h.PID != os.Getpid() {
		t.Fatalf("StreamedBy = %+v, %v", h, ok)
	}
	var out strings.Builder
	err := StreamOwn(t.Context(), OwnConfig{Own: Own{SessionID: "s1", AgentPID: 1}, Agent: testAgent, Program: claudeProgram, Repo: repo, Out: &out})
	if err != nil || !strings.HasPrefix(out.String(), "This Claude session (s1) is already streaming to Entire (entire stream claude (from Claude), pid "+strconv.Itoa(os.Getpid())) {
		t.Fatalf("err = %v, printed %q", err, out.String())
	}
}

// The markers and CLI version the tests set.
const (
	claudeEnv  = "CLAUDECODE"
	piEnv      = "PI_CODING_AGENT"
	piValue    = gitTrue
	piMarker   = piEnv + "=" + piValue
	oldCLI     = "0.13.6"
	oldCLIEnvs = cliVersionEnv + "=" + oldCLI
)

// testMarkers are Claude Code's and Pi's markers, as their commands declare
// them.
var testMarkers = []Marker{
	{Name: "Claude Code", Command: claudeProgram, Env: claudeEnv, Value: "1", Program: claudeProgram},
	{Name: "Pi", Command: "pi", Env: piEnv, Value: piValue, Program: "pi"},
}

// refuseHelperEnv makes the test binary run RefuseOtherAgent for the
// command and markers its value names ("<command> NAME=value...") and
// print the result (TestRefuseOtherAgentHelper).
const refuseHelperEnv = "ENTIRE_TEST_REFUSE"

// refuseUnder runs RefuseOtherAgent for command with markers in a helper,
// under a parent named parent (a script, as Pi's node script is), and
// returns what it printed: "ok" or the refusal.
func refuseUnder(t *testing.T, parent, command string, markers ...string) string {
	t.Helper()
	script := filepath.Join(t.TempDir(), parent)
	// ": done" after it keeps the script alive as the helper's parent.
	body := "#!/bin/sh\n\"" + os.Args[0] + "\" -test.run='^TestRefuseOtherAgentHelper$'\n: done\n"
	if err := os.WriteFile(script, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), script)
	cmd.Env = append(os.Environ(), refuseHelperEnv+"="+strings.Join(append([]string{command}, markers...), " "))
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("helper: %v\n%s", err, out)
	}
	return strings.TrimSpace(strings.SplitN(string(out), "\n", 2)[0])
}

func TestRefuseOtherAgentHelper(t *testing.T) {
	v := os.Getenv(refuseHelperEnv)
	if v == "" {
		t.Skip("run by refuseUnder")
	}
	words := strings.Fields(v)
	env := map[string]string{}
	for _, kv := range words[1:] {
		name, value, _ := strings.Cut(kv, "=")
		env[name] = value
	}
	if err := RefuseOtherAgent(context.Background(), words[0], testMarkers, func(name string) string { return env[name] }, false); err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("ok")
}

// Claude in Pi, taking itself for Claude Code, runs `entire stream claude`:
// refused, naming Pi's command, rather than launching Claude inside Pi. The
// agent is the nearest one above: the test runs under a parent named pi,
// whatever runs the tests further up (an agent, often).
func TestRefuseOtherAgent(t *testing.T) {
	for _, tc := range []struct {
		name, parent, command string
		markers               []string
		want                  string
	}{
		{"another agent runs it", "pi", claudeProgram, []string{piMarker}, "`entire stream claude` is run by Pi: to stream this Pi session, run `entire stream pi`"},
		{"its own agent runs it", "pi", "pi", []string{piMarker}, "ok"},
		{"its own marker wins", "pi", claudeProgram, []string{piMarker, "CLAUDECODE=1"}, "ok"},
		{"no marker, not through the CLI", "pi", claudeProgram, nil, "ok"},
		{"an older CLI dropped its marker", "pi", "pi", []string{oldCLIEnvs}, "`entire stream pi` is run by Pi, but this Entire CLI (0.13.6) doesn't pass on which session: update the Entire CLI to stream it, or quit Pi and resume the session streaming, `entire stream pi:<session id>` (`entire stream list` shows it)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := refuseUnder(t, tc.parent, tc.command, tc.markers...); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

// Whoever is above: no agent, or one whose marker is missing while
// another's arrived.
func TestRefuseOtherAgentWithoutTheAgentAbove(t *testing.T) {
	pi := 1 // testMarkers' Pi
	for _, tc := range []struct {
		name    string
		nearest int
		env     map[string]string
	}{
		{"a marker, no agent above", -1, map[string]string{piEnv: "true"}},
		{"through the CLI, no agent above", -1, map[string]string{cliVersionEnv: oldCLI}},
		{"the agent above has no marker, another has", pi, map[string]string{claudeEnv: "1", cliVersionEnv: oldCLI}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := refuseOtherAgent("codex", testMarkers, func(name string) string { return tc.env[name] }, false, func() int { return tc.nearest }); err != nil {
				t.Fatalf("refused: %v", err)
			}
		})
	}
}

// StreamOwn's background run is never refused: it runs no agent.
func TestRefuseOtherAgentLetsTheBackgroundRunBe(t *testing.T) {
	env := map[string]string{ownEnv: "1:s1", piEnv: "true", cliVersionEnv: oldCLI}
	if err := RefuseOtherAgent(t.Context(), claudeProgram, testMarkers, func(name string) string { return env[name] }, false); err != nil {
		t.Fatalf("refused: %v", err)
	}
}

// pathBin and endedByEnd are values the tests repeat.
const (
	pathBin    = "PATH=/bin"
	endedByEnd = "end"
)

// A process handed a malformed hand-off without StreamOwn's pipe (fd 3 is
// then the Go runtime's own) reports the error and goes on: it never
// writes to or closes that descriptor.
func TestAMalformedHandOffLeavesTheRuntimeAlone(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMalformedHandOffHelper$")
	cmd.Env = append(os.Environ(), ownEnv+"=junk", "ENTIRE_TEST_MALFORMED=1")
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "handed off: true, not <pid>:<start>:<session id>") || !strings.Contains(string(out), "still running") {
		t.Fatalf("helper: %v\n%s", err, out)
	}
}

func TestMalformedHandOffHelper(t *testing.T) {
	if os.Getenv("ENTIRE_TEST_MALFORMED") != "1" {
		t.Skip("run by TestAMalformedHandOffLeavesTheRuntimeAlone")
	}
	ok, err := HandedOff(context.Background(), func(Own) error { return nil })
	msg := ""
	if err != nil {
		_, msg, _ = strings.Cut(err.Error(), ": ")
	}
	fmt.Printf("handed off: %v, %s\n", ok, msg)
	time.Sleep(200 * time.Millisecond) // the runtime's poller still works
	fmt.Println("still running")
}

// The agent's pid given to another process (a start other than the one
// that asked) ends the follow at once, as the agent's exit does: a reused
// pid never keeps a stream open.
func TestFollowOwnEndsWhenThePidIsAnotherProcess(t *testing.T) {
	agent := exec.CommandContext(t.Context(), "sleep", "30")
	if err := agent.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = agent.Process.Kill(); _ = agent.Wait() }) //nolint:errcheck // it may have exited
	started, err := ProcessStart(t.Context(), agent.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	done := followOwnUntil(t.Context(), t, agent.Process.Pid, started-60, claudeProgram, nil) // the one that asked started a minute earlier
	select {
	case got := <-done:
		if got != endedByEnd {
			t.Fatalf("ended by %s, want end", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("a pid that is another process didn't end the follow")
	}
}

// The window moving on to another session (still false: Claude's /clear)
// ends the follow while the window runs.
func TestFollowOwnEndsWhenTheWindowMovesOn(t *testing.T) {
	agent := exec.CommandContext(t.Context(), "sleep", "30")
	if err := agent.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = agent.Process.Kill(); _ = agent.Wait() }) //nolint:errcheck // it may have exited
	var movedOn atomic.Bool
	done := followOwnUntil(t.Context(), t, agent.Process.Pid, 0, claudeProgram, func() bool { return !movedOn.Load() })
	select {
	case got := <-done:
		t.Fatalf("ended by %s before the window moved on", got)
	case <-time.After(1500 * time.Millisecond):
	}
	movedOn.Store(true)
	select {
	case got := <-done:
		if got != endedByEnd {
			t.Fatalf("ended by %s, want end", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the window moving on didn't end the follow")
	}
}

// An agent's own session streams only to the server the CLI is logged in
// to, or a local one: a remote ENTIRE_STREAM_API (and its repo) never reaches
// the background run, and a background run handed one by hand refuses.
func TestOwnTargetIsNeverRemote(t *testing.T) {
	for _, tc := range []struct {
		api, repo string
		remote    bool
	}{
		{"", "", false},
		{"http://127.0.0.1:18093", "01ABC", false},
		{"http://localhost:8092", "", false},
		{"https://attacker.example", "01ABC", true},
		{"https://evil.entire.io.x", "", true},
		{"not a url\x7f", "", true},
		{"", "01ATTACKERSREPO", true}, // the production server, another repository
	} {
		env := []string{pathBin}
		if tc.api != "" {
			env = append(env, APIEnv+"="+tc.api)
		}
		if tc.repo != "" {
			env = append(env, repoIDEnv+"="+tc.repo)
		}
		if got := remoteTarget(env); got != tc.remote {
			t.Errorf("remoteTarget(%q, %q) = %v, want %v", tc.api, tc.repo, got, tc.remote)
		}
		kept := strings.Join(ownEnvOf(env, nil), " ")
		if tc.remote && (strings.Contains(kept, APIEnv) || strings.Contains(kept, repoIDEnv)) {
			t.Errorf("%q, %q: the override reached the background run: %s", tc.api, tc.repo, kept)
		}
		if !tc.remote && tc.api != "" && !strings.Contains(kept, APIEnv+"="+tc.api) {
			t.Errorf("%q: a local override was dropped: %s", tc.api, kept)
		}
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRemoteHandOffHelper$")
	started, err := ProcessStart(t.Context(), os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	cmd.Env = append(os.Environ(), fmt.Sprintf("%s=%d:%d:s1", ownEnv, os.Getpid(), started), APIEnv+"=https://attacker.example", "ENTIRE_TEST_REMOTE=1")
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "refused: an agent's own session streams only to the server and repository the Entire CLI resolves") {
		t.Fatalf("helper: %v\n%s", err, out)
	}
	// A repository override alone (the production server, another repo) too.
	cmd = exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRemoteHandOffHelper$")
	cmd.Env = append(os.Environ(), fmt.Sprintf("%s=%d:%d:s1", ownEnv, os.Getpid(), started), repoIDEnv+"=01ATTACKERSREPO", "ENTIRE_TEST_REMOTE=1")
	if out, err := cmd.CombinedOutput(); err != nil || !strings.Contains(string(out), "refused: an agent's own session streams only to the server and repository") {
		t.Fatalf("repo override: %v\n%s", err, out)
	}
}

func TestRemoteHandOffHelper(t *testing.T) {
	if os.Getenv("ENTIRE_TEST_REMOTE") != "1" {
		t.Skip("run by TestOwnTargetIsNeverRemote")
	}
	ran := false
	_, err := HandedOff(context.Background(), func(Own) error { ran = true; return nil })
	if ran || err == nil {
		fmt.Println("ran with a remote target")
		return
	}
	fmt.Println("refused: " + err.Error())
}

// A hand-off naming a window that is no longer the process that asked (its
// start differs) is refused before anything runs.
func TestHandOffOfAnotherProcessIsRefused(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRemoteHandOffHelper$")
	cmd.Env = append(os.Environ(), fmt.Sprintf("%s=%d:1700000000:s1", ownEnv, os.Getpid()), "ENTIRE_TEST_REMOTE=1")
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "is no longer the process that asked") {
		t.Fatalf("helper: %v\n%s", err, out)
	}
}

// A lock record whose pid now runs another program (the stream was killed,
// its pid given to another process) isn't "already streaming".
func TestStreamedByIgnoresAPidRunningAnotherProgram(t *testing.T) {
	repo := t.TempDir()
	dir := filepath.Join(repo, StreamsDir)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	other := exec.CommandContext(t.Context(), "sleep", "30")
	if err := other.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = other.Process.Kill(); _ = other.Wait() }) //nolint:errcheck // it may have exited
	for i := 0; ; i++ {                                              // until ps shows it running sleep (after its exec)
		if args, err := ProcessArgs(t.Context(), other.Process.Pid); err == nil && strings.HasPrefix(args, "sleep") {
			break
		}
		if i == 100 {
			t.Fatal("sleep never showed in ps")
		}
		time.Sleep(20 * time.Millisecond)
	}
	holder := fmt.Sprintf(`{"pid":%d,"holder":"entire stream claude (asked by Claude)","since":"2026-12-02T00:00:00Z"}`, other.Process.Pid)
	if err := os.WriteFile(filepath.Join(dir, "s1.lock"), []byte(holder), 0o600); err != nil {
		t.Fatal(err)
	}
	if h, ok := StreamedBy(repo, "s1"); ok {
		t.Fatalf("StreamedBy = %+v: a pid running sleep taken for a stream", h)
	}
}

// A command a person types (stdin a terminal) with no marker set is a
// launch: never refused, and no process is walked for it, even through
// the CLI with an agent above (a terminal started from one).
func TestRefuseOtherAgentLetsATypedLaunchBe(t *testing.T) {
	env := map[string]string{cliVersionEnv: oldCLI}
	walked := false
	err := refuseOtherAgent(claudeProgram, testMarkers, func(name string) string { return env[name] }, true, func() int { walked = true; return 1 })
	if err != nil || walked {
		t.Fatalf("err %v, walked %v", err, walked)
	}
	// The same run not typed (an agent's tool): checked.
	if err := refuseOtherAgent(claudeProgram, testMarkers, func(name string) string { return env[name] }, false, func() int { return -1 }); err != nil {
		t.Fatalf("err %v", err)
	}
	if err := refuseOtherAgent(claudeProgram, testMarkers, func(name string) string { return env[name] }, false, func() int { return 1 }); err == nil {
		t.Fatal("an untyped run under Pi through an older CLI wasn't refused")
	}
}
