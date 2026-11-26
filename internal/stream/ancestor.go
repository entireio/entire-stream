package stream

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// maxAncestors bounds the walk up check-edit's parent processes.
const maxAncestors = 64

// agentAncestors reports which of agents (programs named "codex" or
// "claude", or whose path holds that name: Claude Code's
// versions/<version> binary) run as ancestors of this process: an
// inherited session ID (CODEX_THREAD_ID, CLAUDE_CODE_SESSION_ID) names the
// agent that started this one only while it still runs above it; a
// terminal multiplexer's server started by Codex keeps the variable for
// whatever it starts later. One ps call lists the processes (about 20 ms)
// for all of them. Where that can't be told, every one is taken as an
// ancestor (the ID trusted, as given): on Windows, and when ps can't run
// (Codex's macOS sandbox refuses /bin/ps). A variable for tests.
var agentAncestors = defaultAgentAncestors

func defaultAgentAncestors(ctx context.Context, agents ...string) map[string]bool {
	all := func() map[string]bool {
		found := map[string]bool{}
		for _, a := range agents {
			found[a] = true
		}
		return found
	}
	if runtime.GOOS == "windows" {
		return all()
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "ps", "-A", "-o", "pid=,ppid=,command=").Output()
	if err != nil {
		return all() // can't be told: trusted, as on Windows
	}
	type proc struct {
		ppid    int
		command string
	}
	procs := map[int]proc{}
	for _, line := range strings.Split(string(out), "\n") {
		f := strings.Fields(line)
		if len(f) < 3 {
			continue
		}
		pid, err1 := strconv.Atoi(f[0])
		ppid, err2 := strconv.Atoi(f[1])
		if err1 == nil && err2 == nil {
			procs[pid] = proc{ppid, strings.Join(f[2:], " ")}
		}
	}
	if len(procs) == 0 {
		return all()
	}
	found := map[string]bool{}
	pid := os.Getppid()
	for range maxAncestors {
		p, ok := procs[pid]
		if !ok || pid <= 1 {
			break
		}
		for _, a := range agents {
			if runsAgent(p.command, a) {
				found[a] = true
			}
		}
		pid = p.ppid
	}
	return found
}

// runsAgent reports whether a process's command line runs agent: its
// program is named so (codex, claude, node …/claude), or its program's
// path is in a folder named so (Claude Code's …/claude/versions/2.1.x).
func runsAgent(command, agent string) bool {
	fields := strings.Fields(command)
	for i, f := range fields {
		if i > 1 {
			break // the program, or an interpreter's script
		}
		if filepath.Base(f) == agent || strings.Contains(filepath.ToSlash(f), "/"+agent+"/") {
			return true
		}
	}
	return false
}
