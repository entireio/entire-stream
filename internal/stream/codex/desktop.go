package codex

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

// desktopWriter identifies the app-server holding this exact thread's writer file.
// A shared server can hold several threads, even in the same checkout.
func desktopWriter(ctx context.Context, home, id string) (int, error) {
	if runtime.GOOS != "darwin" {
		return 0, errors.New("native Codex Desktop attachment requires macOS")
	}
	dir := filepath.Join(home, "thread-writer-locks")
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() {
		return 0, errors.New("cannot confirm the Codex thread writer directory")
	}
	path := filepath.Join(dir, id+".lock")
	info, err = os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return 0, fmt.Errorf("no writer file for Codex Desktop thread %s", id)
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	// Ask for all holders so an ambiguous result fails closed.
	out, err := exec.CommandContext(ctx, "/usr/sbin/lsof", "-nP", "-Fp", path).Output() //nolint:gosec // validated thread ID and absolute system tool
	var pid int
	for line := range strings.Lines(string(out)) {
		if n, ok := strings.CutPrefix(strings.TrimSpace(line), "p"); ok {
			if pid != 0 {
				return 0, fmt.Errorf("multiple holders of the writer file for Codex Desktop thread %s", id)
			}
			value, parseErr := strconv.Atoi(n)
			if parseErr != nil || value <= 1 {
				return 0, errors.New("invalid Codex Desktop writer PID")
			}
			pid = value
		}
	}
	if err != nil || pid == 0 {
		return 0, fmt.Errorf("cannot confirm a writer for Codex Desktop thread %s", id)
	}
	// ps comm gives the executable path independently of the arguments, including spaces.
	comm, err := exec.CommandContext(ctx, "/bin/ps", "-ww", "-o", "comm=", "-p", strconv.Itoa(pid)).Output() //nolint:gosec // fixed ps arguments and numeric PID from lsof
	if err != nil || filepath.Base(strings.TrimSpace(string(comm))) != "codex" {
		return 0, errors.New("the thread writer is not Codex")
	}
	args, err := exec.CommandContext(ctx, "/bin/ps", "-ww", "-o", "args=", "-p", strconv.Itoa(pid)).Output() //nolint:gosec // fixed ps arguments and numeric PID from lsof
	tail, ok := strings.CutPrefix(strings.TrimSpace(string(args)), strings.TrimSpace(string(comm))+" ")
	words := strings.Fields(tail)
	// Desktop can set global Codex configuration before the subcommand.
	for len(words) >= 2 && words[0] == "-c" && strings.Contains(words[1], "=") {
		words = words[2:]
	}
	if err != nil || !ok || len(words) == 0 || words[0] != "app-server" {
		return 0, errors.New("the thread writer is not a Codex app-server")
	}
	return pid, nil
}
