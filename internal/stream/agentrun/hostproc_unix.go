//go:build unix

package agentrun

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
)

// detach starts cmd in a session of its own: no terminal's signals reach
// it, and it outlives the command that started it.
func detach(cmd *exec.Cmd) { cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true} }

// nobodyListens reports whether dialing a host's socket failed because
// nothing is there: no socket file, a file that isn't a socket (macOS:
// ENOTSOCK), or nothing listening on it.
func nobodyListens(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ENOTSOCK)
}

// connReset reports whether a host's connection was reset: the host died.
func connReset(err error) bool { return errors.Is(err, syscall.ECONNRESET) }

// terminateHost asks process p to end (SIGTERM).
func terminateHost(p *os.Process) error { return p.Signal(syscall.SIGTERM) } //nolint:wrapcheck // the caller kills it then
