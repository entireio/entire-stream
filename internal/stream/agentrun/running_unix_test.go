//go:build unix

package agentrun_test

import "syscall"

func running(pid int) bool { return syscall.Kill(pid, 0) == nil }
