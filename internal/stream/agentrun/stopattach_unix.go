//go:build unix

package agentrun

import (
	"fmt"
	"syscall"
)

// signalAttach asks the attach pid to close its session's stream (SIGINT, a
// first Ctrl-C) or to stop and leave it open (SIGTERM).
func signalAttach(pid int, closing bool) error {
	sig := syscall.SIGTERM
	if closing {
		sig = syscall.SIGINT
	}
	if err := syscall.Kill(pid, sig); err != nil {
		return fmt.Errorf("signal the attach (pid %d): %w", pid, err)
	}
	return nil
}
