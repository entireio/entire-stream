//go:build windows

package agentrun

import (
	"fmt"
	"syscall"
)

// createNoWindow is CREATE_NO_WINDOW (not in package syscall): the detached
// worker gets a hidden console of its own so terminal events don't reach it.
const createNoWindow = 0x08000000

// detachedAttr starts a detached attach worker in its own process group, on
// a hidden console.
func detachedAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{CreationFlags: syscall.CREATE_NEW_PROCESS_GROUP | createNoWindow}
}

func ignoreDetachedSignals() {}

// ignoreBrokenPipe has no SIGPIPE to ignore here: a write to a closed pipe
// fails.
func ignoreBrokenPipe() {}

func stopHint(pid int) string {
	return fmt.Sprintf("taskkill /PID %d", pid)
}
