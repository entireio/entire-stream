//go:build windows

package selfupdate

import "syscall"

// detachedProcess is DETACHED_PROCESS (not in package syscall): no console,
// so none of the terminal's console events (Ctrl-C, Ctrl-Break, close)
// reach the upgrade.
const detachedProcess = 0x00000008

// detached starts the upgrade in its own process group without a console.
func detached() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{CreationFlags: syscall.CREATE_NEW_PROCESS_GROUP | detachedProcess}
}
