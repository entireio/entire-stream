//go:build unix && !linux

package agentrun

import (
	"os/exec"
	"syscall"
)

// StartAgent starts the console's agent in a process group of its own and
// returns its Wait's result once it exits. (If the host dies, the agent's
// stdin closes: Claude finishes its turn and exits.)
func StartAgent(cmd *exec.Cmd) (<-chan error, error) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
	if err := cmd.Start(); err != nil {
		return nil, err //nolint:wrapcheck // the driver says what failed to start
	}
	startWatcher(cmd.Process.Pid)
	exited := make(chan error, 1)
	go func() {
		err := cmd.Wait()
		stopLeftovers(cmd.Process.Pid)
		exited <- err
	}()
	return exited, nil
}
