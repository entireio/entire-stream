//go:build unix

package agentrun

import (
	"errors"
	"os"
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

// closeRequest is what `entire stream stop --close` sends an attach
// (SIGUSR1): close the session's stream, as a first Ctrl-C does, but never
// "stop at once" (windDown).
var closeRequest os.Signal = syscall.SIGUSR1

// forwardSignal sends sig to the agent p.
func forwardSignal(p *os.Process, sig os.Signal) {
	_ = p.Signal(sig) //nolint:errcheck // the agent may have exited already
}
