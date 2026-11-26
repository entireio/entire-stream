//go:build windows

package agentrun

import "syscall"

// createNoWindow is CREATE_NO_WINDOW (not in package syscall): a console of
// its own that is never shown.
const createNoWindow = 0x08000000

// detachedAttr starts a background process in its own process group, on a
// hidden console: none of the agent's console events reach it.
func detachedAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{CreationFlags: syscall.CREATE_NEW_PROCESS_GROUP | createNoWindow}
}
