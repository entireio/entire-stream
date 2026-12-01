//go:build unix

package streamtest

import "syscall"

func alive(pid int) bool { return syscall.Kill(pid, 0) == nil }
func terminate(pid int)  { _ = syscall.Kill(pid, syscall.SIGTERM) } //nolint:errcheck // alive says if it ended
func kill(pid int)       { _ = syscall.Kill(pid, syscall.SIGKILL) } //nolint:errcheck // as above
