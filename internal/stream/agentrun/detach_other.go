//go:build !unix && !windows

package agentrun

import "syscall"

// detachedAttr has nothing to set without a Unix session or a Windows
// console.
func detachedAttr() *syscall.SysProcAttr { return nil }
