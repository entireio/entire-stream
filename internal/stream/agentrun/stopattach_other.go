//go:build !unix

package agentrun

import (
	"errors"
	"fmt"
	"os"
)

// signalAttach can only end the attach pid here, the stream left open: a
// process has no Ctrl-C to send another console's. An attach started with
// --host-pid closes its stream when that process exits.
func signalAttach(pid int, closing bool) error {
	if closing {
		return errors.New("closing an attach's stream from another process isn't supported on Windows: `entire stream stop` (without --close) stops it and leaves the stream open; an attach with --host-pid closes it when that process exits")
	}
	p, err := os.FindProcess(pid)
	if err != nil {
		return fmt.Errorf("find the attach (pid %d): %w", pid, err)
	}
	if err := p.Kill(); err != nil {
		return fmt.Errorf("end the attach (pid %d): %w", pid, err)
	}
	return nil
}
