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
// spike's (2026-12-01), until agent_id, the task_* events,
// local_command_outcome, terminal_slash_commands and mid-turn joining are
// dated in Claude's changelog.
const MinConsoleVersion = "2.1.333"

// headlessFlags drive Claude through stdin and stdout: stream-JSON both
// ways, permission requests as control requests, a prompt echoed when
// Claude takes it in. (Open question 1: --permission-prompts host if it
// behaves the same.)
var headlessFlags = []string{"-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose",
	"--permission-prompt-tool", "stdio", "--replay-user-messages"}

// HeadlessArgs is claude's command line for the console: the driver's
// flags, the session (new with --session-id, or --resume), then the
// user's own arguments, which the caller has checked.
func HeadlessArgs(sessionID string, resume bool, user []string) []string {
	args := append([]string(nil), headlessFlags...)
	if resume {
		args = append(args, "--resume", sessionID)
	} else {
		args = append(args, "--session-id", sessionID)
	}
	return append(args, user...)
}

// Version runs `bin --version` and returns its version ("2.1.333").
func Version(ctx context.Context, bin string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, bin, "--version").Output()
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
