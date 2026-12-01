//go:build windows

package agentrun

import "syscall"

// createNoWindow is CREATE_NO_WINDOW (not in package syscall): a hidden
// console of its own, so none of the terminal's console events (Ctrl-C,
// Ctrl-Break, close) reach the background follow.
const createNoWindow = 0x08000000

// detached starts a background follow in its own process group, on a
// hidden console.
func detached() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{CreationFlags: syscall.CREATE_NEW_PROCESS_GROUP | createNoWindow}
}
