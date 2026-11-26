//go:build unix

package agentrun

import "syscall"

// detachedAttr puts a background process in its own session: out of the
// hook's process group and without a controlling terminal.
func detachedAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setsid: true}
}
