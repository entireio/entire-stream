//go:build !unix

package agentrun_test

import "os"

// running is whether pid can still be found; FindProcess fails on Windows
// for a process that is gone.
func running(pid int) bool {
	p, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	_ = p.Release() //nolint:errcheck // a lookup only
	return true
}
