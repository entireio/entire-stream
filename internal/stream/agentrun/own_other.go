//go:build !unix

package agentrun

import "os"

// readyPipe is never there: StreamOwn runs on unix only.
func readyPipe() bool { return false }

// keepReadyPipe has nothing to do: StreamOwn runs on unix only.
func keepReadyPipe() {}

// killGroup kills process pid: StreamOwn runs on unix only.
func killGroup(pid int) {
	if p, err := os.FindProcess(pid); err == nil {
		_ = p.Kill() //nolint:errcheck // it may have exited
	}
}
