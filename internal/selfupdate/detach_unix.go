//go:build unix

package selfupdate

import "syscall"

// detached puts the upgrade in its own session: out of the terminal's
// process group (no SIGINT from Ctrl-C, no SIGHUP when it closes) and
// without a controlling terminal.
func detached() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setsid: true}
}
