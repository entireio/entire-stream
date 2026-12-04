//go:build unix

package console

import (
	"errors"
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

// nobodyListens reports whether dialing a host's socket failed because
// nothing is there: no socket file, a file that isn't a socket (macOS:
// ENOTSOCK), or nothing listening on it.
func nobodyListens(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ENOTSOCK)
}

// resizeSignals tell a terminal's size changed.
var resizeSignals = []os.Signal{syscall.SIGWINCH}
