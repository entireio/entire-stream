package agentrun

import (
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"syscall"

	"golang.org/x/sys/windows"
)

// detach starts cmd detached from this console, in a process group of its
// own: it outlives the command that started it.
func detach(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: windows.DETACHED_PROCESS | syscall.CREATE_NEW_PROCESS_GROUP}
}

// nobodyListens reports whether dialing a host's socket (AF_UNIX here
// too) failed because nothing is there: no socket file, or nothing
// listening on it (Winsock's own errors, not syscall's).
func nobodyListens(err error) bool {
	return errors.Is(err, windows.WSAECONNREFUSED) || errors.Is(err, fs.ErrNotExist)
}

// connReset reports whether a host's connection was reset: the host died.
func connReset(err error) bool { return errors.Is(err, windows.WSAECONNRESET) }

// terminateHost can't ask a process to end on Windows: the caller kills it.
func terminateHost(*os.Process) error { return errors.ErrUnsupported }
