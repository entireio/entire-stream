//go:build !(darwin || dragonfly || freebsd || linux || netbsd || openbsd)

package livestream

import (
	"fmt"
	"os"
)

// lockFile opens path as the lock file without locking it: this package
// uses the standard library only, which has no file lock on these systems
// (Windows among them). A second observer on the same checkout is then not
// refused; the two would take turns replacing each other's streams.
func lockFile(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600) //nolint:gosec // the path is the caller's state path
	if err != nil {
		return nil, fmt.Errorf("open the stream state lock: %w", err)
	}
	return f, nil
}
