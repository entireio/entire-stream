//go:build unix

package console

import (
	"bytes"
	"errors"
	"os"
	"strconv"
	"syscall"
)

// processRunning reports whether process pid exists and runs (one of
// another user included). On Linux a zombie, which nobody reaped (a host
// whose parent is gone, in a container without an init), is gone.
func processRunning(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	if err != nil && !errors.Is(err, syscall.EPERM) {
		return false
	}
	return !zombie(pid)
}

// zombie reports whether /proc/<pid>/stat (Linux only) says pid ended and
// awaits its parent's Wait.
func zombie(pid int) bool {
	stat, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return false
	}
	// "<pid> (<name, maybe with spaces and parentheses>) <state> ..."
	return bytes.HasPrefix(bytes.TrimSpace(stat[bytes.LastIndexByte(stat, ')')+1:]), []byte("Z"))
}
