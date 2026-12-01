//go:build unix

package agentrun

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
	"time"
)

// StartAgent starts the console's agent in a process group of its own and
// returns its Wait's result once it exits.
func StartAgent(cmd *exec.Cmd) (<-chan error, error) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
	if err := cmd.Start(); err != nil {
		return nil, err //nolint:wrapcheck // the driver says what failed to start
	}
	exited := make(chan error, 1)
	go func() {
		err := cmd.Wait()
		stopLeftovers(cmd.Process.Pid)
		exited <- err
	}()
	return exited, nil
}

// leftoverWait is how long what the agent left in its group (background
// shells) gets to stop after SIGTERM before SIGKILL.
var leftoverWait = 5 * time.Second

// stopLeftovers stops what the agent left in its process group pgid once
// it exited: SIGTERM, then SIGKILL to whatever is still there.
func stopLeftovers(pgid int) {
	if syscall.Kill(-pgid, syscall.SIGTERM) != nil {
		return // nothing left (ESRCH)
	}
	for deadline := time.Now().Add(leftoverWait); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if syscall.Kill(-pgid, 0) != nil {
			return
		}
	}
	_ = syscall.Kill(-pgid, syscall.SIGKILL) //nolint:errcheck // gone meanwhile (ESRCH) is as good
}

// KillAgent sends SIGKILL to the agent's process group: StopAgent's
// SIGTERM was not enough.
func KillAgent(p *os.Process) error {
	err := syscall.Kill(-p.Pid, syscall.SIGKILL)
	if errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err //nolint:wrapcheck // the driver says what failed
}

// StopAgent sends SIGTERM to the agent's process group.
func StopAgent(p *os.Process) error {
	err := syscall.Kill(-p.Pid, syscall.SIGTERM)
	if errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err //nolint:wrapcheck // as above
}
