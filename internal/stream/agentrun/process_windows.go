//go:build windows

package agentrun

import (
	"errors"
	"math"
	"os"
	"syscall"
)

const (
	processQueryLimitedInformation = 0x1000 // PROCESS_QUERY_LIMITED_INFORMATION
	stillActive                    = 259    // STILL_ACTIVE, the exit code of a process still running
)

// processRunning reports whether process pid is still running: one that
// has exited reads as gone even while a handle to it stays open (where
// os.FindProcess still succeeds). One this user may not open is taken for
// running. A reused pid reads as running.
func processRunning(pid int) bool {
	if pid <= 0 || pid > math.MaxUint32 {
		return false
	}
	h, err := syscall.OpenProcess(processQueryLimitedInformation, false, uint32(pid))
	if err != nil {
		return errors.Is(err, syscall.ERROR_ACCESS_DENIED)
	}
	defer syscall.CloseHandle(h) //nolint:errcheck // a query handle
	var code uint32
	if err := syscall.GetExitCodeProcess(h, &code); err != nil {
		return true
	}
	return code == stillActive
}

// closeRequest is nil here: there is no signal for `entire stream stop
// --close` to send (signalAttach refuses it).
var closeRequest os.Signal

// forwardSignal does nothing here: Windows sends a process only os.Kill, and
// the SIGTERM this process sees (its console closed, a logoff or a shutdown)
// is a console event Windows sends to every process on the console, the
// agent included.
func forwardSignal(*os.Process, os.Signal) {}
