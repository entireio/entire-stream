//go:build unix

package agentrun

import "syscall"

// readyPipe reports whether ownReadyFD is open write-only, as StreamOwn's
// pipe is: in any other process the descriptor may be the Go runtime's own
// (its kqueue, which macOS even reports as a FIFO), and nothing here may
// write to or close that.
func readyPipe() bool {
	flags, _, errno := syscall.Syscall(syscall.SYS_FCNTL, ownReadyFD, syscall.F_GETFL, 0)
	return errno == 0 && int(flags)&syscall.O_ACCMODE == syscall.O_WRONLY
}

// keepReadyPipe marks the ready pipe close-on-exec: the processes this run
// starts before it reports (git, entire) don't hold it open.
func keepReadyPipe() {
	if readyPipe() {
		syscall.CloseOnExec(ownReadyFD)
	}
}

// killGroup kills process pid's group: Detach starts it in its own session,
// so its group holds what it started (entire, git) too.
func killGroup(pid int) {
	_ = syscall.Kill(-pid, syscall.SIGKILL) //nolint:errcheck // it may have exited
}
