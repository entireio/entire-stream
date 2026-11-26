//go:build unix

package agentguide

import "syscall"

// alive reports whether process pid still runs (a zombie counts as gone:
// it ran to its end).
func alive(pid int) bool {
	if syscall.Kill(pid, 0) != nil {
		return false
	}
	var ws syscall.WaitStatus
	got, _ := syscall.Wait4(pid, &ws, syscall.WNOHANG, nil) //nolint:errcheck // not our child: ECHILD, still alive
	return got != pid
}
