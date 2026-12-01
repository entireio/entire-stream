//go:build unix

package agentrun

import (
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"time"
)

// watchExec is the watcher's command line: this binary again (entire
// stream's root runs the watcher when WatchEnv is set). Tests replace it
// (SetWatchExec).
var watchExec = func() *exec.Cmd {
	self, err := os.Executable()
	if err != nil {
		self = os.Args[0]
	}
	return exec.Command(self) //nolint:gosec // ourselves; it outlives the host on purpose
}

// SetWatchExec makes the host start its watcher with f (tests: the test
// binary). It is not safe to call while agents start.
func SetWatchExec(f func() *exec.Cmd) { watchExec = f }

// The watcher's timing: how often it looks, and how long the agent's
// group gets between SIGTERM and SIGKILL.
const (
	watchEvery = 250 * time.Millisecond
	watchGrace = 500 * time.Millisecond
)

// startWatcher starts the watcher of the agent's process group pgid, in a
// session of its own so it outlives this host; a watcher that can't start
// leaves the agent to its own end (stdin's EOF; Pdeathsig on Linux).
func startWatcher(pgid int) {
	cmd := watchExec()
	cmd.Env = append(cmd.Environ(), fmt.Sprintf("%s=%d %d", WatchEnv, os.Getpid(), pgid))
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	cmd.Stdin, cmd.Stdout, cmd.Stderr = nil, nil, nil
	if cmd.Start() == nil {
		go func() { _ = cmd.Wait() }() //nolint:errcheck // reaped if it ends first
	}
}

// runWatcher watches host and the agent's group pgid ("<host> <pgid>"):
// once the group is gone it ends; once the host is (this process is
// re-parented), it stops the group: SIGTERM, then SIGKILL.
func runWatcher(spec string) {
	var host, pgid int
	if _, err := fmt.Sscanf(spec, "%d %d", &host, &pgid); err != nil || pgid <= 1 {
		return
	}
	for {
		if syscall.Kill(-pgid, 0) != nil {
			return // the agent ended: nothing to watch
		}
		if os.Getppid() != host {
			break // the host died
		}
		time.Sleep(watchEvery)
	}
	_ = syscall.Kill(-pgid, syscall.SIGTERM) //nolint:errcheck // gone meanwhile is as good
	for deadline := time.Now().Add(watchGrace); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if syscall.Kill(-pgid, 0) != nil {
			return
		}
	}
	_ = syscall.Kill(-pgid, syscall.SIGKILL) //nolint:errcheck // as above
}
