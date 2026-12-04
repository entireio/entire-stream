package console

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/windows"
)

// errSocketHeld is a socket another host of the session holds.
var errSocketHeld = errors.New("a host of this session already listens here")

// socketHeld reports whether a host holds socket's lock (a host runs
// there), without creating or holding anything.
func socketHeld(socket string) bool {
	f, err := os.Open(socket + ".lock") //nolint:gosec // in the per-user folder runDir checked
	if err != nil {
		return false
	}
	defer f.Close()
	var ol windows.Overlapped
	err = windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &ol)
	if err == nil {
		_ = windows.UnlockFileEx(windows.Handle(f.Fd()), 0, 1, 0, &ol) //nolint:errcheck // closing releases it too
		return false
	}
	return errors.Is(err, windows.ERROR_LOCK_VIOLATION)
}

// claimSocket takes socket's lock (<socket>.lock, held until release), so
// one host only listens there, and removes a socket a crashed host left.
func claimSocket(socket string) (release func(), err error) {
	f, err := os.OpenFile(socket+".lock", os.O_RDWR|os.O_CREATE, 0o600) //nolint:gosec // in the per-user folder runDir checked
	if err != nil {
		return nil, fmt.Errorf("lock %s: %w", socket, err)
	}
	var ol windows.Overlapped
	if err := windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &ol); err != nil {
		_ = f.Close()
		if errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
			return nil, fmt.Errorf("%s: %w", socket, errSocketHeld)
		}
		return nil, fmt.Errorf("lock %s: %w", socket, err)
	}
	if err := os.Remove(socket); err != nil && !errors.Is(err, os.ErrNotExist) {
		_ = f.Close()
		return nil, fmt.Errorf("remove the stale %s: %w", socket, err)
	}
	return func() { _ = f.Close() }, nil // closing releases the lock
}
