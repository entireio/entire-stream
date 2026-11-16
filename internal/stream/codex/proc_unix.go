//go:build unix

package codex

import (
	"bufio"
	"bytes"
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

	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// procTimeout bounds each ps or lsof run.
const procTimeout = 5 * time.Second

// otherCodex lists the interactive codex processes (see codexTUI) whose
// folder is dir, other than this process's descendants (the codex this run
// launched): a new session saved in dir may be theirs. It reads the process
// list with ps and each codex's folder from /proc/<pid>/cwd (Linux) or lsof
// (macOS, the BSDs). It fails when it can't tell: ps fails, or a codex's
// folder can't be read and no other codex is found in dir.
func otherCodex(dir string) ([]int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), procTimeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, "ps", "-axo", "pid=,ppid=,args=").Output()
	if err != nil {
		return nil, fmt.Errorf("list processes (ps): %w", err)
	}
	type proc struct {
		pid, ppid int
		args      string
	}
	var procs []proc
	parent := map[int]int{}
	sc := bufio.NewScanner(bytes.NewReader(out))
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 3 {
			continue
		}
		pid, err1 := strconv.Atoi(fields[0])
		ppid, err2 := strconv.Atoi(fields[1])
		if err1 != nil || err2 != nil {
			continue
		}
		parent[pid] = ppid
		procs = append(procs, proc{pid: pid, ppid: ppid, args: strings.Join(fields[2:], " ")})
	}
	self := os.Getpid()
	ours := func(pid int) bool {
		for i := 0; pid > 1 && i < 4096; i++ {
			if pid == self {
				return true
			}
			pid = parent[pid]
		}
		return false
	}
	want := agentrun.Resolved(dir)
	var found []int
	var unknown error
	for _, p := range procs {
		if ours(p.pid) || !codexTUI(p.args) {
			continue
		}
		cwd, err := processDir(ctx, p.pid)
		if err != nil {
			if unknown == nil {
				unknown = fmt.Errorf("the folder of codex process %d: %w", p.pid, err)
			}
			continue
		}
		if agentrun.Resolved(cwd) == want {
			found = append(found, p.pid)
		}
	}
	if len(found) == 0 && unknown != nil {
		return nil, unknown
	}
	return found, nil
}

// codexTUI reports whether a process's arguments are an interactive codex:
// the program is named codex and its first positional argument isn't one of
// codex's other subcommands (its app-server and daemon, exec, mcp, …).
func codexTUI(args string) bool {
	fields := strings.Fields(args)
	if len(fields) == 0 || filepath.Base(fields[0]) != codexBinName {
		return false
	}
	for _, a := range scanCodexArgs(fields[1:], 0) {
		if a.option == "--" {
			return true
		}
		if a.option == "" && !a.value {
			_, other := codexSubcommands[a.text]
			return !other
		}
	}
	return true
}

// processDir is process pid's working folder.
func processDir(ctx context.Context, pid int) (string, error) {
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
