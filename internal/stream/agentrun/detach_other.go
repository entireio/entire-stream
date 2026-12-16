//go:build !unix && !windows

package agentrun

import (
	"fmt"
	"syscall"
)

// detachedAttr has nothing to set where there is neither a Unix session nor
// a Windows console.
func detachedAttr() *syscall.SysProcAttr { return nil }

func ignoreDetachedSignals() {}

// ignoreBrokenPipe has no SIGPIPE to ignore here: a write to a closed pipe
// fails.
func ignoreBrokenPipe() {}

func stopHint(pid int) string {
	return fmt.Sprintf("kill %d", pid)
}
