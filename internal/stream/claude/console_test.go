//nolint:goconst // claude's arguments, as typed
package claude

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	agent "github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

const consoleID = "3f2c9a10-5b7e-4c1d-9e8f-0a1b2c3d4e5f"

// TestMain hides an installed claude: no test can reach the real one;
// those that need claude put the fake first on PATH.
func TestMain(m *testing.M) {
	if agentrun.RunWatcherIfAsked() { // a session host's watcher
		os.Exit(0)
	}
	// The host starts its watcher as this test binary, running no test.
	agentrun.SetWatchExec(func() *exec.Cmd {
		cmd := exec.Command(os.Args[0], "-test.run=^$") //nolint:noctx // it outlives the host, as a watcher does
		cmd.Env = append(os.Environ(), "GORACE="+strings.TrimSpace(os.Getenv("GORACE")+" atexit_sleep_ms=0"))
		return cmd
	})
	if _, ok := os.LookupEnv(hostArgsEnv); ok { // a session host: its PATH is the test's, fake claude first
		os.Exit(m.Run())
	}
	var keep []string
	for _, dir := range filepath.SplitList(os.Getenv("PATH")) {
		if _, err := os.Stat(filepath.Join(dir, claudeBinName)); err != nil {
			keep = append(keep, dir)
		}
	}
	if err := os.Setenv("PATH", strings.Join(keep, string(os.PathListSeparator))); err != nil {
		panic(err)
	}
	if runtime.GOOS != "windows" { // there the fakes, shell scripts, skip their tests
		for _, tool := range []string{"git", "sh"} {
			if _, err := exec.LookPath(tool); err != nil {
				fmt.Fprintf(os.Stderr, "claude tests: %s is not on PATH once the folders holding claude are dropped: %v\n", tool, err)
				os.Exit(1)
			}
		}
	}
	// The command starts its session host as this test binary's
	// TestConsoleHostHelper: a process of its own, as entire-stream is.
	agentrun.SetHostExec(func(args []string) *exec.Cmd {
		data, err := json.Marshal(args)
		if err != nil {
			panic(err)
		}
		cmd := exec.Command(os.Args[0], "-test.run=^TestConsoleHostHelper$") //nolint:noctx // it outlives the command, as a host does
		cmd.Env = append(os.Environ(), hostArgsEnv+"="+string(data), "GORACE="+strings.TrimSpace(os.Getenv("GORACE")+" atexit_sleep_ms=0"))
		startedHosts.add(cmd)
		return cmd
	})
	os.Exit(m.Run())
}

// startedHosts are the session hosts the tests' commands started, in order.
var startedHosts hostList

type hostList struct {
	mu   sync.Mutex
	cmds []*exec.Cmd
}

func (l *hostList) add(cmd *exec.Cmd) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.cmds = append(l.cmds, cmd)
}

func (l *hostList) since(n int) []*exec.Cmd {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.cmds[n:])
}

func (l *hostList) len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.cmds)
}

// endHostsAtCleanup ends, when the test ends, the session hosts started
// from now on (SIGTERM, as a closed terminal does; SIGKILL if one doesn't
// end) and waits for their processes to exit. A host writes the session's
// console state into the checkout as it ends, after it left the registry,
// so the test's folders are removed only once no host can write there.
// Registered after the test's folders, it runs before their removal.
func endHostsAtCleanup(t *testing.T) {
	t.Helper()
	n := startedHosts.len()
	t.Cleanup(func() {
		for _, cmd := range startedHosts.since(n) {
			if cmd.Process == nil {
				continue // never started
			}
			_ = cmd.Process.Signal(syscall.SIGTERM) //nolint:errcheck // one that ended already is as good
			if !hostExited(cmd.Process, 30*time.Second) {
				t.Errorf("session host %d did not end on SIGTERM", cmd.Process.Pid)
				_ = cmd.Process.Kill() //nolint:errcheck // as above
				hostExited(cmd.Process, 30*time.Second)
			}
		}
	})
}

// hostExited waits up to d for p to have exited and been reaped (StartHost
// waits for it): signalling it then fails with os.ErrProcessDone.
func hostExited(p *os.Process, d time.Duration) bool {
	for deadline := time.Now().Add(d); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if errors.Is(p.Signal(syscall.Signal(0)), os.ErrProcessDone) {
			return true
		}
	}
	return false
}

// hostArgsEnv carries the host's arguments to TestConsoleHostHelper.
const hostArgsEnv = "ENTIRE_STREAM_TEST_HOST_ARGS"

// TestConsoleHostHelper is the session host the command starts: the test
// binary running Run with the command's arguments, as entire-stream runs
// stream.Run with them.
func TestConsoleHostHelper(t *testing.T) {
	data, ok := os.LookupEnv(hostArgsEnv)
	if !ok {
		t.Skip("the session host of the console tests")
	}
	var argv []string
	if err := json.Unmarshal([]byte(data), &argv); err != nil || len(argv) == 0 || argv[0] != Name {
		fmt.Fprintf(os.Stderr, "host args %q: %v\n", data, err)
		os.Exit(2)
	}
	if err := Run(context.Background(), argv[1:], strings.NewReader(""), io.Discard, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(0)
}

// TestFakeClaudeHelper is the fake claude of streamtest.ConsoleClaude.
func TestFakeClaudeHelper(t *testing.T) { streamtest.FakeClaudeHelper(t) }

func TestConsoleRefusesTheDriversArguments(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{
		{"-p"}, {"--print"}, {"--input-format", "text"}, {"--output-format=json"}, {"--permission-prompt-tool", "mcp__x"},
		{"--permission-prompts", "host"}, {"--session-id", consoleID}, {"--resume", "x"}, {"-r", "x"}, {"--resume"},
		{"--continue"}, {"-c"}, {"--fork-session"}, {"--replay-user-messages"}, {"--resume", consoleID, "--continue"},
	} {
		_, _, err := consoleArgs(args)
		if err == nil || !strings.Contains(err.Error(), "--console drives claude") {
			t.Errorf("%q: %v, want refused", args, err)
		}
	}
	for _, args := range [][]string{
		{}, {"--model", "haiku"}, {"--permission-mode", "acceptEdits"}, {"--dangerously-skip-permissions"}, {"--add-dir", "../other"},
	} {
		if resume, rest, err := consoleArgs(args); err != nil || resume != "" || !slices.Equal(rest, args) {
			t.Errorf("%q: %q %q %v, want passed as they are", args, resume, rest, err)
		}
	}
}

// --resume <session-id> (what entire stream claude:<id> --console passes)
// is the session to resume, not an argument for claude.
func TestConsoleTakesTheResumedSession(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{
		{"--model", "haiku", "--resume", consoleID}, {"--resume=" + consoleID, "--model", "haiku"}, {"-r", consoleID, "--model", "haiku"},
	} {
		resume, rest, err := consoleArgs(args)
		if err != nil || resume != consoleID || !slices.Equal(rest, []string{"--model", "haiku"}) {
			t.Errorf("%q: %q %q %v", args, resume, rest, err)
		}
	}
}

func TestSkipsPermissions(t *testing.T) {
	t.Parallel()
	for args, want := range map[string]bool{
		"--dangerously-skip-permissions":      true,
		"--permission-mode bypassPermissions": true,
		"--permission-mode=bypassPermissions": true,
		"--permission-mode acceptEdits":       false,
		"--model haiku":                       false,
	} {
		if got := skipsPermissions(strings.Fields(args)); got != want {
			t.Errorf("%q: %v, want %v", args, got, want)
		}
	}
}

func TestNoWebNeedsConsole(t *testing.T) {
	t.Parallel()
	_, err := parseClaudeFlags([]string{"--no-web"}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "--no-web goes with --console") {
		t.Fatalf("%v", err)
	}
}

// entire stream claude --console with no claude on PATH: the catalogue's
// message, before anything starts.
func TestConsoleWithoutClaude(t *testing.T) {
	dir := streamtest.Checkout(t)
	streamtest.LiveEnv(t, dir, "", "http://127.0.0.1:1", t.TempDir())
	var errout bytes.Buffer
	err := Run(t.Context(), []string{"--console"}, strings.NewReader(""), io.Discard, &errout)
	want := "✗ Claude Code not found on PATH; the console needs ≥ 2.1.333\n  → Install it (curl -fsSL https://claude.ai/install.sh | bash), then rerun entire stream claude --console\n"
	if err == nil || errout.String() != want {
		t.Fatalf("Run = %v, printed\n%s\nwant\n%s", err, errout.String(), want)
	}
}

// Resuming a console session of this checkout (entire stream claude:<id>
// expands to claude -- --resume <id>) runs the console again.
func TestResumingAConsoleSessionRunsTheConsole(t *testing.T) {
	dir := streamtest.Checkout(t)
	streamtest.LiveEnv(t, dir, "", "http://127.0.0.1:1", t.TempDir())
	project, err := agentrun.ResolveCheckout(t.Context(), ".")
	if err != nil {
		t.Fatal(err)
	}
	streamtest.AppendTo(t, filepath.Join(project.Repo, agentrun.ConsoleDir, consoleID+".json"), `{"lastSeq":0,"running":false}`)
	var errout bytes.Buffer
	err = Run(t.Context(), []string{"--", resumeOption, consoleID}, strings.NewReader(""), io.Discard, &errout)
	if err == nil || !strings.Contains(errout.String(), "Claude Code not found on PATH; the console needs") {
		t.Fatalf("Run = %v, printed\n%s\nwant the console's check", err, errout.String())
	}
}

// Claude's mode, as the terminal's status line shows it; a mode it doesn't
// know shows as Claude says it.
func TestModeLabel(t *testing.T) {
	t.Parallel()
	for mode, want := range map[string]string{
		"default": "Ask", "acceptEdits": "Accept edits", "plan": "Plan", "bypassPermissions": "Bypass", "auto": "Auto mode",
		"dontAsk": "dontAsk", "": "",
	} {
		if got := modeLabel(mode); got != want {
			t.Errorf("modeLabel(%q) = %q, want %q", mode, got, want)
		}
	}
	r, ok := report(agent.Output{Kind: agent.OutInit, Init: agent.Init{Version: "2.1.333", PermissionMode: "auto", Model: "claude-haiku-5-5"}})
	if !ok || r.ModeLabel != "Auto mode" || r.Model != "claude-haiku-5-5" || r.PermissionMode != "auto" {
		t.Fatalf("report %+v", r)
	}
	r, ok = report(agent.Output{Kind: agent.OutSubagents, Subagents: []agent.Subagent{{ID: "t1", Description: "find", Type: "Explore", ToolUseID: "toolu_A"}}})
	if !ok || r.Kind != agentrun.ReportSubagents || len(r.Subagents) != 1 || r.Subagents[0].Type != "Explore" || r.Subagents[0].ToolUseID != "toolu_A" {
		t.Fatalf("report %+v", r)
	}
}
