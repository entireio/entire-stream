//go:build unix

package e2e

import (
	"bytes"
	"os"
	"strconv"
	"syscall"
)

// running reports whether process pid exists and runs: a zombie (on Linux,
// one nobody reaped, as in a container without an init) is gone.
func running(pid int) bool {
	if pid <= 0 || syscall.Kill(pid, 0) != nil {
		return false
	}
	stat, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat") // Linux only
	if err != nil {
		return true
	}
	// "<pid> (<name, maybe with spaces and parentheses>) <state> ..."
	rest := bytes.TrimSpace(stat[bytes.LastIndexByte(stat, ')')+1:])
	return !bytes.HasPrefix(rest, []byte("Z"))
}
