package opencode

import (
	"os/exec"
	"syscall"
)

// ownGroup puts an opencode command in a process group of its own, for
// which Windows turns Ctrl-C off: the console sends a Ctrl-C to every
// process attached to it (see group_unix.go).
func ownGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: syscall.CREATE_NEW_PROCESS_GROUP}
}
