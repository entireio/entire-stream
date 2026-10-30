//go:build !unix

package streamcmd

import "os"

// processRunning reports whether process pid exists: on Windows,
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
