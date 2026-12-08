//go:build unix

package agentrun

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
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

// WindowPID is the one process of this user whose command line match
// accepts and whose working folder is dir: the agent's window there, which
// OpenCode 2 runs its commands apart from. It fails with ErrNoWindow or
// ErrSeveralWindows.
func WindowPID(ctx context.Context, match func(args string) bool, dir string) (int, error) {
	out, err := exec.CommandContext(ctx, "ps", "-U", strconv.Itoa(os.Getuid()), "-o", "pid=,args=").Output() //nolint:gosec // our arguments
	if err != nil {
		return 0, fmt.Errorf("list processes: %w", err)
	}
	want := Resolved(dir)
	var found []int
	for line := range strings.Lines(string(out)) {
		pidText, args, _ := strings.Cut(strings.TrimSpace(line), " ")
		pid, err := strconv.Atoi(pidText)
		if err != nil || pid == os.Getpid() || !match(strings.TrimSpace(args)) {
			continue
		}
		if cwd, err := ProcessDir(ctx, pid); err == nil && Resolved(cwd) == want {
			found = append(found, pid)
		}
	}
	switch len(found) {
	case 0:
		return 0, ErrNoWindow
	case 1:
		return found[0], nil
	default:
		return 0, ErrSeveralWindows
	}
}

// ProcessDir is process pid's working folder: /proc/<pid>/cwd on Linux,
// lsof elsewhere.
func ProcessDir(ctx context.Context, pid int) (string, error) {
	if runtime.GOOS == "linux" {
		dir, err := os.Readlink("/proc/" + strconv.Itoa(pid) + "/cwd")
		if err != nil {
			return "", fmt.Errorf("read its cwd: %w", err)
		}
		return dir, nil
	}
	out, err := exec.CommandContext(ctx, "lsof", "-a", "-d", "cwd", "-Fn", "-p", strconv.Itoa(pid)).Output() //nolint:gosec // a process ID, as a number
	if err != nil {
		return "", fmt.Errorf("lsof: %w", err)
	}
	for line := range strings.SplitSeq(string(out), "\n") {
		if dir, ok := strings.CutPrefix(line, "n"); ok && filepath.IsAbs(dir) {
			return dir, nil
		}
	}
	return "", errors.New("lsof printed no folder")
}

// ProcessExe is the executable process pid runs, absolute: /proc on
// Linux, lsof's first text file elsewhere.
func ProcessExe(ctx context.Context, pid int) (string, error) {
	if runtime.GOOS == "linux" {
		exe, err := os.Readlink("/proc/" + strconv.Itoa(pid) + "/exe")
		if err != nil {
			return "", fmt.Errorf("read its executable: %w", err)
		}
		return exe, nil
	}
	out, err := exec.CommandContext(ctx, "lsof", "-a", "-d", "txt", "-Fn", "-p", strconv.Itoa(pid)).Output() //nolint:gosec // a process ID, as a number
	if err != nil {
		return "", fmt.Errorf("lsof: %w", err)
	}
	for line := range strings.SplitSeq(string(out), "\n") {
		if exe, ok := strings.CutPrefix(line, "n"); ok && filepath.IsAbs(exe) {
			return exe, nil
		}
	}
	return "", errors.New("lsof printed no executable")
}

// ProcessArgs is process pid's command line (ps's args).
func ProcessArgs(ctx context.Context, pid int) (string, error) {
	_, args, err := parentOf(ctx, pid)
	return args, err
}

// lstartLayout is ps's lstart, its spaces collapsed ("Mon Dec 7 10:00:00
// 2026"), on macOS and Linux alike.
const lstartLayout = "Mon Jan 2 15:04:05 2006"

// ProcessStart is when process pid started, in Unix seconds (ps's lstart):
// with the pid, the process's identity, which a pid the system gives
// another process after this one exits doesn't share (an exec keeps it).
func ProcessStart(ctx context.Context, pid int) (int64, error) {
	cmd := exec.CommandContext(ctx, "ps", "-o", "lstart=", "-p", strconv.Itoa(pid)) //nolint:gosec // a process ID, as a number
	cmd.Env = append(os.Environ(), "LC_ALL=C")                                      // lstart is in the locale's words ("lun. 7 déc."): English, always
	out, err := cmd.Output()
	if err != nil {
		return 0, fmt.Errorf("ps %d: %w", pid, err)
	}
	t, err := time.ParseInLocation(lstartLayout, strings.Join(strings.Fields(string(out)), " "), time.Local)
	if err != nil {
		return 0, fmt.Errorf("ps %d: start %q: %w", pid, strings.TrimSpace(string(out)), err)
	}
	return t.Unix(), nil
}

// HasTerminal reports whether process pid has a controlling terminal (ps's
// tty): an agent's window someone types into has one; a run a script, a
// scheduler or another program started has none.
func HasTerminal(ctx context.Context, pid int) (bool, error) {
	out, err := exec.CommandContext(ctx, "ps", "-o", "tty=", "-p", strconv.Itoa(pid)).Output() //nolint:gosec // a process ID, as a number
	if err != nil {
		return false, fmt.Errorf("ps %d: %w", pid, err)
	}
	tty := strings.TrimSpace(string(out))
	return tty != "" && strings.Trim(tty, "?-") != "", nil
}
