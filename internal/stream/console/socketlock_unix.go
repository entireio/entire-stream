//go:build unix

package console

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

// errSocketHeld is a socket another host of the session holds.
var errSocketHeld = errors.New("a host of this session already listens here")

// socketHeld reports whether a host holds socket's lock (a host runs
// there), without creating or holding anything.
func socketHeld(socket string) bool {
	f, err := os.OpenFile(socket+".lock", os.O_RDONLY|syscall.O_NOFOLLOW, 0) //nolint:gosec // in the per-user folder runDir checked
	if err != nil {
		return false
	}
	defer f.Close()
	// A host claiming the socket at this very instant finds it held for
	// that moment and retries (listenWhenFree): harmless.
	return errors.Is(syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB), syscall.EWOULDBLOCK) // closing releases a lock taken
}

// claimSocket takes socket's lock (<socket>.lock, held until release), so
// one host only listens there, and removes a socket a crashed host left.
// The lock's descriptor is close-on-exec (os.OpenFile's O_CLOEXEC): the
// agent never inherits it.
func claimSocket(socket string) (release func(), err error) {
	f, err := os.OpenFile(socket+".lock", os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0o600) //nolint:gosec // in the per-user folder runDir checked
	if err != nil {
		return nil, fmt.Errorf("lock %s: %w", socket, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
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
