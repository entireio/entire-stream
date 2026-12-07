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

// claudeRun runs `entire stream claude args...` as Claude Code's shell tool
// would: from a fake window named claude, through the Entire CLI (its
// version cli; "" for not through it), with no Claude marker (an older CLI
// dropped it) and a fake claude first on PATH (a run that wrongly launches
// claude launches it, never the developer's own). It returns what the
// command printed and its exit code.
func claudeRun(t *testing.T, cli string, args ...string) (string, string) {
	t.Helper()
	base := t.TempDir()
	out, code := filepath.Join(base, "out"), filepath.Join(base, "code")
	fake := streamtest.Script(t, "claude", "echo fake claude launched\nexit 3\n")
	window := streamtest.Script(t, "claude", `"$BIN" stream claude "$@" > '`+out+`' 2>&1
echo $? > '`+code+`'
`)
	_, api := streamtest.NewIngest(t)
	streamtest.LiveEnv(t, streamtest.Checkout(t), fake, api, filepath.Join(base, "home"))
	t.Setenv("ENTIRE_CLI_VERSION", cli)
	cmd := exec.CommandContext(t.Context(), window, args...)
	cmd.Env = append(os.Environ(), "BIN="+os.Args[0], rootMainEnv+"=1")
	if err := cmd.Run(); err != nil {
		t.Fatalf("window: %v", err)
	}
	printed, _ := os.ReadFile(out) //nolint:errcheck // empty when missing
	exit, _ := os.ReadFile(code)   //nolint:errcheck // as above
	return string(printed), strings.TrimSpace(string(exit))
}

// Claude runs `entire stream claude` through an Entire CLI that drops its
// marker (before cli/1913): refused, saying to update the CLI, and no claude
// is launched in Claude's tool.
func TestClaudesRunThroughAnOlderCLIIsRefused(t *testing.T) {
	out, code := claudeRun(t, "0.13.6")
	if code != "1" || !strings.Contains(out, "this Entire CLI (0.13.6) doesn't pass on which session: update the Entire CLI") {
		t.Fatalf("exit %s, printed %q", code, out)
	}
}

// With claude arguments it launches claude as ever; not through the CLI,
// nothing is checked either.
func TestClaudesRunWithArgumentsOrNotThroughTheCLILaunches(t *testing.T) {
	if out, _ := claudeRun(t, "0.13.6", "--", "-p", "hi"); !strings.Contains(out, "fake claude launched") {
		t.Fatalf("with arguments: printed %q", out)
	}
	if out, _ := claudeRun(t, ""); !strings.Contains(out, "fake claude launched") {
		t.Fatalf("not through the CLI: printed %q", out)
	}
}
