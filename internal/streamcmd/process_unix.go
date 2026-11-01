//go:build unix

package streamcmd

import (
	"errors"
	"syscall"
)

// processRunning reports whether process pid exists (one of another user
// included). A reused pid reads as running, which only keeps a log longer.
func processRunning(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}
