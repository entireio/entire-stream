//go:build unix

package agentrun

import (
	"os/exec"
	"syscall"
)

// detach starts cmd in a session of its own: no terminal's signals reach
// it, and it outlives the command that started it.
func detach(cmd *exec.Cmd) { cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true} }
