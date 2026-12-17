//go:build !unix && !windows

package agentrun

import (
	"syscall"
)

// detachedAttr has nothing to set where there is neither a Unix session nor
// a Windows console.
func detachedAttr() *syscall.SysProcAttr { return nil }

func ignoreDetachedSignals() {}
