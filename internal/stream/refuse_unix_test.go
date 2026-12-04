//go:build unix

package stream

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// agentRun runs `entire stream args...` as the agent program name's shell
// tool would: from a fake window named name, with env set, a fake claude
// first on PATH (a run that wrongly launches claude launches it, never the
// developer's own) and no agent's marker but env's. It returns what the
// command printed and its exit code.
func agentRun(t *testing.T, name string, env map[string]string, args ...string) (string, string) {
	t.Helper()
	base := t.TempDir()
	out, code := filepath.Join(base, "out"), filepath.Join(base, "code")
	fake := streamtest.Script(t, "claude", "echo fake claude launched\nexit 3\n")
	window := streamtest.Script(t, name, `"$BIN" stream "$@" > '`+out+`' 2>&1
echo $? > '`+code+`'
`)
	_, api := streamtest.NewIngest(t)
	// A fake entire, no agent's marker and no CLI version, in a checkout.
	streamtest.LiveEnv(t, streamtest.Checkout(t), fake, api, filepath.Join(base, "home"))
	for k, v := range env {
		t.Setenv(k, v)
	}
	cmd := exec.CommandContext(t.Context(), window, args...)
	cmd.Env = append(os.Environ(), "BIN="+os.Args[0], rootMainEnv+"=1")
	if err := cmd.Run(); err != nil {
		t.Fatalf("window: %v", err)
	}
	printed, _ := os.ReadFile(out) //nolint:errcheck // empty when missing
	exit, _ := os.ReadFile(code)   //nolint:errcheck // as above
	return string(printed), strings.TrimSpace(string(exit))
}

// Claude in Pi, taking itself for Claude Code, runs `entire stream claude`:
// refused, naming Pi's command, and no claude is launched in Pi's tool.
func TestAnotherAgentsRunIsRefused(t *testing.T) {
	out, code := agentRun(t, "pi", map[string]string{"PI_CODING_AGENT": "true"}, "claude")
	if code != "1" || !strings.Contains(out, "`entire stream claude` is run by Pi: to stream this Pi session, run `entire stream pi`") {
		t.Fatalf("exit %s, printed %q", code, out)
	}
}

// Claude runs `entire stream claude` through an Entire CLI that drops its
// markers (before cli#3284): refused, saying to update the CLI, and no
// claude is launched in Claude's tool.
func TestAnAgentsRunThroughAnOlderCLIIsRefused(t *testing.T) {
	out, code := agentRun(t, "claude", map[string]string{"ENTIRE_CLI_VERSION": "0.13.6"}, "claude")
	if code != "1" || !strings.Contains(out, "this Entire CLI (0.13.6) doesn't pass on which session: update the Entire CLI") {
		t.Fatalf("exit %s, printed %q", code, out)
	}
}

// With agent arguments it launches the agent as ever, whoever runs it.
func TestAnAgentRunWithAgentArgumentsLaunches(t *testing.T) {
	out, code := agentRun(t, "pi", map[string]string{"PI_CODING_AGENT": "true"}, "claude", "--", "-p", "hi")
	if !strings.Contains(out, "fake claude launched") {
		t.Fatalf("exit %s, printed %q", code, out)
	}
}
