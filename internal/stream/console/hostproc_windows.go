package console

import (
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"syscall"

	"golang.org/x/sys/windows"
)

// startDetached starts the command newCmd makes apart from this console,
// in a process group of its own, so it outlives the command that started
// it: with a console of its own that has no window (CREATE_NO_WINDOW),
// which the programs it starts (Claude, entire, git) share, so none of them
// opens a window. It also leaves the job this command may run in
// (CREATE_BREAKAWAY_FROM_JOB: a terminal's or a CI runner's job kills its
// processes when it ends); a job that doesn't allow breakaway refuses that
// (access denied), and a fresh command starts without it.
func startDetached(newCmd func() *exec.Cmd) (*exec.Cmd, error) {
	const flags = windows.CREATE_NO_WINDOW | syscall.CREATE_NEW_PROCESS_GROUP
	return startWithFallback(newCmd, []*syscall.SysProcAttr{
		{CreationFlags: flags | windows.CREATE_BREAKAWAY_FROM_JOB},
		{CreationFlags: flags},
	}, func(err error) bool { return errors.Is(err, windows.ERROR_ACCESS_DENIED) })
}

// nobodyListens reports whether dialing a host's socket (AF_UNIX here too)
// failed because nothing is there: no socket file, or nothing listening on
// it (Winsock's own errors, not syscall's).
func nobodyListens(err error) bool {
	return errors.Is(err, windows.WSAECONNREFUSED) || errors.Is(err, fs.ErrNotExist)
}

// terminateHost can't ask a process to end on Windows: the caller kills it.
func terminateHost(*os.Process) error { return errors.ErrUnsupported }

// hostSignals are what ends a host here: a console's close, logoff or
// shutdown event (a host has no console of its own).
var hostSignals = []os.Signal{os.Interrupt, syscall.SIGTERM}

// resizeSignals: none on Windows (the view asks the console's size).
var resizeSignals []os.Signal

// processRunning reports whether process pid exists.
func processRunning(pid int) bool {
	if pid <= 0 {
		return false
	}
	h, err := windows.OpenProcess(windows.SYNCHRONIZE, false, uint32(pid)) //nolint:gosec // a pid fits
	if err != nil {
		return false
	}
	defer windows.CloseHandle(h) //nolint:errcheck // read only
	// A process that ended is signalled, however it ended and whatever its
	// exit code (259 is a legal one).
	ev, err := windows.WaitForSingleObject(h, 0)
	return err == nil && ev == uint32(windows.WAIT_TIMEOUT)
}

// runWatcher does nothing here: the agent's job object ends it with the
// host.
func runWatcher(string) {}
