//go:build unix

package agentrun

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

// claimSocket takes socket's lock (<socket>.lock, held until release), so
// one host only listens there, and removes a socket a crashed host left.
// The lock's descriptor is close-on-exec (os.OpenFile's O_CLOEXEC): Claude
// and what it starts never inherit it.
func claimSocket(socket string) (release func(), err error) {
	f, err := os.OpenFile(socket+".lock", os.O_RDWR|os.O_CREATE|noFollow, 0o600) //nolint:gosec // in the per-user folder RunDir checked
	if err != nil {
		return nil, fmt.Errorf("lock %s: %w", socket, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("a host of this session already listens on %s", socket)
		}
		return nil, fmt.Errorf("lock %s: %w", socket, err)
	}
	if err := os.Remove(socket); err != nil && !errors.Is(err, os.ErrNotExist) {
		_ = f.Close()
		return nil, fmt.Errorf("remove the stale %s: %w", socket, err)
	}
	return func() { _ = f.Close() }, nil // closing releases the lock
}
