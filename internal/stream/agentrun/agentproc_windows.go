//go:build windows

package agentrun

import (
	"os"
	"os/exec"
	"syscall"
)

// StartAgent starts the agent in a new process group, so a Ctrl-C in the
// console reaches only entire stream. (PR 2 adds a job object.)
func StartAgent(cmd *exec.Cmd) (<-chan error, error) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.CreationFlags |= syscall.CREATE_NEW_PROCESS_GROUP
	if err := cmd.Start(); err != nil {
		return nil, err //nolint:wrapcheck // the driver says what failed to start
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	return exited, nil
}

// StopAgent kills the agent (its children die with the job in PR 2).
func StopAgent(p *os.Process) error { return p.Kill() } //nolint:wrapcheck // as above

// KillAgent kills the agent.
func KillAgent(p *os.Process) error { return p.Kill() } //nolint:wrapcheck // the driver says what failed
