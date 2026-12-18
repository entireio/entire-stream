//go:build !unix && !windows

package agentrun

import "os"

// processRunning reports whether process pid exists: there,
// os.FindProcess fails for one that doesn't. A reused pid reads as running,
// which only keeps a log longer.
func processRunning(pid int) bool {
	if pid <= 0 {
		return false
	}
	p, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	_ = p.Release()
	return true
}

// forwardSignal does nothing here: Windows sends a process only os.Kill, and
// the SIGTERM this process sees (its console closed, a logoff or a shutdown)
// is a console event Windows sends to every process on the console, the
// agent included.
func forwardSignal(*os.Process, os.Signal) {}
