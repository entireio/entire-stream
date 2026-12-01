//go:build !unix && !windows

package agentrun

import "syscall"

// detached has nothing to set where there is neither a Unix session nor a
// Windows console.
func detached() *syscall.SysProcAttr { return nil }
