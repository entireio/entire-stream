//go:build unix

package console

import (
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"time"
)

// The watcher's timing: how often it looks, and how long the agent's group
// gets between SIGTERM and SIGKILL.
const (
	watchEvery = 250 * time.Millisecond
	watchGrace = 500 * time.Millisecond
)

// startWatcher starts the watcher of the agent's process group pgid (this
// binary again), in a session of its own so it outlives this host. A
// watcher that can't start leaves the agent to its own end (stdin's EOF;
// Pdeathsig on Linux), which the host's log (its stderr) says.
func startWatcher(pgid int) {
	self, err := os.Executable()
	if err == nil {
		err = launchWatcher(self, pgid)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "console: the agent's watcher did not start (%v): if this host is killed, the agent finishes its current turn before it ends\n", err)
	}
}

// launchWatcher runs self as the watcher of pgid.
func launchWatcher(self string, pgid int) error {
	cmd := exec.Command(self) //nolint:noctx // ourselves; it outlives the host on purpose
	cmd.Env = append(cmd.Environ(), fmt.Sprintf("%s=%d %d", watchEnv, os.Getpid(), pgid))
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return err //nolint:wrapcheck // startWatcher says what failed
	}
	go func() { _ = cmd.Wait() }() //nolint:errcheck // reaped if it ends first
	return nil
}

// runWatcher watches the host and the agent's group ("<host> <pgid>"): once
// the group is gone it ends; once the host is (this process is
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
