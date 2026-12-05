package claude

import (
	"context"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// MinConsoleVersion is the oldest Claude Code the console drives: the
// headless stream-JSON input, --permission-prompt-tool stdio and the
// interrupt control request. The contract tests (contract_headless_test.go)
// and the console's checklist confirm it against each release.
const MinConsoleVersion = "2.1.0"

// headlessFlags drive Claude through stdin and stdout: stream-JSON both
// ways, and its permission requests as control requests on stdout.
var headlessFlags = []string{
	"-p",
	"--input-format", "stream-json",
	"--output-format", "stream-json",
	"--verbose",
	"--permission-prompt-tool", "stdio",
}

// HeadlessArgs is claude's command line for the console: the driver's
// flags, the session (a new one with --session-id, else --resume), then the
// user's own arguments, which the caller has checked (none of them chooses
// the session or the input and output formats).
func HeadlessArgs(sessionID string, resume bool, user []string) []string {
	args := make([]string, 0, len(headlessFlags)+2+len(user))
	args = append(args, headlessFlags...)
	if resume {
		args = append(args, "--resume", sessionID)
	} else {
		args = append(args, "--session-id", sessionID)
	}
	return append(args, user...)
}

// versionWait bounds `claude --version`.
const versionWait = 10 * time.Second

// Version runs `bin --version` and returns the version it prints first
// ("2.1.3" of "2.1.3 (Claude Code)").
func Version(ctx context.Context, bin string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, versionWait)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "--version")
	cmd.WaitDelay = time.Second // a shim's child holding stdout can't outlive versionWait
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("%s --version: %w", bin, err)
	}
	v := parseVersion(string(out))
	if v == "" {
		return "", fmt.Errorf("%s --version printed no version", bin)
	}
	return v, nil
}

func parseVersion(out string) string {
	fields := strings.Fields(out)
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
}

// VersionAtLeast compares dotted numeric versions; anything unreadable is
// too old.
func VersionAtLeast(v, minimum string) bool {
	a, b := strings.Split(v, "."), strings.Split(minimum, ".")
	for i := range b {
		if i >= len(a) {
			return false
		}
		x, err1 := strconv.Atoi(a[i])
		y, err2 := strconv.Atoi(b[i])
		if err1 != nil || err2 != nil {
			return false
		}
		if x != y {
			return x > y
		}
	}
	return true
}
