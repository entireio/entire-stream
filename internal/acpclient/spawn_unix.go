//go:build unix

package acpclient

import (
	"os/exec"
	"syscall"
)

// isolate puts the agent in its own process group so a terminal Ctrl-C
// (SIGINT to the foreground group) does not reach it, and makes context
// cancellation kill the whole group, including children such as npx's node.
func isolate(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
}

// KillGroup kills every process left in the agent's process group, e.g. a
// child that outlived the agent itself. Safe to call after the agent exited.
func KillGroup(cmd *exec.Cmd) {
	if cmd.Process != nil {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
}
