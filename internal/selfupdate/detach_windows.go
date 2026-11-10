//go:build windows

package selfupdate

import "syscall"

// createNoWindow is CREATE_NO_WINDOW (not in package syscall): the upgrade
// gets a console of its own that is never shown, which the CLI and the git
// it runs share, so none of them opens a window; being a different console
// from the terminal's, none of the terminal's console events (Ctrl-C,
// Ctrl-Break, close) reach it.
const createNoWindow = 0x08000000

// detached starts the upgrade in its own process group, on a hidden console.
func detached() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{CreationFlags: syscall.CREATE_NEW_PROCESS_GROUP | createNoWindow}
}
