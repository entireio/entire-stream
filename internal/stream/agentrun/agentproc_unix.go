//go:build unix

package agentrun

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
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
	go func() { exited <- cmd.Wait() }()
	return exited, nil
}

// StopAgent sends SIGTERM to the agent's process group.
func StopAgent(p *os.Process) error {
	err := syscall.Kill(-p.Pid, syscall.SIGTERM)
	if errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err //nolint:wrapcheck // as above
}
