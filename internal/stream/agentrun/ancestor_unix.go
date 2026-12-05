//go:build unix

package agentrun

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
)

// maxAncestors bounds the walk up from this process.
const maxAncestors = 32

// AncestorPID is the nearest ancestor of this process (its parent first)
// whose command line (ps's args) match accepts; 0 when none is, up to pid 1
// or maxAncestors up, or when ps fails.
func AncestorPID(ctx context.Context, match func(args string) bool) int {
	pid := os.Getppid()
	for i := 0; i < maxAncestors && pid > 1; i++ {
		parent, args, err := parentOf(ctx, pid)
		if err != nil {
			return 0
		}
		if match(args) {
			return pid
		}
		pid = parent
	}
	return 0
}

// parentOf is pid's parent and command line, from ps (macOS and Linux).
func parentOf(ctx context.Context, pid int) (int, string, error) {
	out, err := exec.CommandContext(ctx, "ps", "-o", "ppid=,args=", "-p", strconv.Itoa(pid)).Output() //nolint:gosec // our arguments
	if err != nil {
		return 0, "", fmt.Errorf("ps %d: %w", pid, err)
	}
	ppid, args, _ := strings.Cut(strings.TrimSpace(string(out)), " ")
	n, err := strconv.Atoi(ppid)
	if err != nil {
		return 0, "", fmt.Errorf("ps %d: %q", pid, out)
	}
	return n, strings.TrimSpace(args), nil
}

// ProcessArgs is process pid's command line (ps's args).
func ProcessArgs(ctx context.Context, pid int) (string, error) {
	_, args, err := parentOf(ctx, pid)
	return args, err
}
