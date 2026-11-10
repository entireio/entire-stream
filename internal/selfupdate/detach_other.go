//go:build !unix && !windows

package selfupdate

import "syscall"

// detached has nothing to set where there is neither a Unix session nor a
// Windows console.
func detached() *syscall.SysProcAttr { return nil }
