//go:build unix

package opencode

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
)

// ownGroup puts an opencode command in a process group of its own, out of
// the reach of a Ctrl-C at the terminal, which goes to every process of its
// foreground group (see group_windows.go).
func ownGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// Out of the terminal's reach, what it started is ended with it when
	// it is cut short (timed out, stopped or hurried).
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err //nolint:wrapcheck // exec reports it as it is
	}
}
