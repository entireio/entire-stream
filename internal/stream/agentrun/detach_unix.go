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
// SIGPIPE (the parent closes the stdout startup pipe after reading the link).
func ignoreDetachedSignals() {
	signal.Ignore(syscall.SIGHUP, syscall.SIGPIPE)
}

// ignoreBrokenPipe keeps a write to a closed stdout or stderr (a plugin
// host that died) from ending this process: the write fails instead.
func ignoreBrokenPipe() {
	signal.Ignore(syscall.SIGPIPE)
}

func stopHint(pid int) string {
	return fmt.Sprintf("kill %d", pid)
}
