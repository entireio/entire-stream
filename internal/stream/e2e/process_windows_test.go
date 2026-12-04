package e2e

import "os"

// running reports whether process pid exists.
func running(pid int) bool {
	p, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	_ = p.Release() //nolint:errcheck // a handle only
	return true
}
