package streamtest

import "os"

// The console tests skip on Windows (their fakes are shell scripts); a
// host that ran there is killed.
func alive(pid int) bool {
	p, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	_ = p.Release() //nolint:errcheck // a handle only
	return true
}

func terminate(pid int) { kill(pid) }

func kill(pid int) {
	if p, err := os.FindProcess(pid); err == nil {
		_ = p.Kill() //nolint:errcheck // gone already is as good
	}
}
