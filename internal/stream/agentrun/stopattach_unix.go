//go:build unix

package agentrun

import (
	"fmt"
	"syscall"
)

// signalAttach asks the attach pid to close its session's stream (its close
// request, SIGUSR1: unlike a SIGINT, never "stop at once" when a close
// already runs) or to stop and leave it open (SIGTERM).
func signalAttach(pid int, closing bool) error {
	sig := syscall.SIGTERM
	if closing {
		sig = syscall.SIGUSR1
	}
	if err := syscall.Kill(pid, sig); err != nil {
		return fmt.Errorf("signal the attach (pid %d): %w", pid, err)
	}
	return nil
}
