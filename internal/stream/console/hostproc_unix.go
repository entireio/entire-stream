//go:build unix

package console

import (
	"os"
	"os/exec"
	"syscall"
)

// detach starts cmd in a session of its own: no terminal's signals reach
// it, and it outlives the command that started it.
func detach(cmd *exec.Cmd) { cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true} }

// terminateHost asks process p to end (SIGTERM).
func terminateHost(p *os.Process) error { return p.Signal(syscall.SIGTERM) } //nolint:wrapcheck // the caller kills it then

// hostSignals are the signals that end a host: SIGTERM and SIGHUP (it has
// no terminal: someone sent them).
var hostSignals = []os.Signal{syscall.SIGTERM, syscall.SIGHUP}

// resizeSignals tell a terminal's size changed.
var resizeSignals = []os.Signal{syscall.SIGWINCH}
