//go:build unix

package agentrun

import (
	"fmt"
	"os/signal"
	"syscall"
)

// detachedAttr puts a detached attach worker in its own session: out of the
// caller's process group (no SIGINT from Ctrl-C, no SIGHUP when the shell
// tool exits) and without a controlling terminal.
func detachedAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setsid: true}
}

// ignoreDetachedSignals ignores SIGHUP (terminal/shell tool exit) and
// SIGPIPE (the parent stops reading the stdout startup pipe after the
// streaming line, its ack timeout or a cancel).
func ignoreDetachedSignals() {
	signal.Ignore(syscall.SIGHUP, syscall.SIGPIPE)
}

func stopHint(pid int) string {
	return fmt.Sprintf("kill %d", pid)
}
