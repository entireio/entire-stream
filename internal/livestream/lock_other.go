//go:build !(darwin || dragonfly || freebsd || linux || netbsd || openbsd || windows)

package livestream

import (
	"fmt"
	"os"
	"path/filepath"
)

// noFollow is not available here; os.Root still refuses links that leave
// the directory, and openFile refuses an existing link.
const noFollow = 0

// lockFile opens name in dir as the lock file without locking it: this
// package uses the standard library only, which has no file lock on these
// systems. A second observer of the same session is then not refused; the
// two would take turns replacing each other's streams.
func lockFile(dir *os.Root, name string, holder []byte) (*os.File, error) {
	f, err := openFile(dir, name, os.O_RDWR|os.O_CREATE)
	if err != nil {
		return nil, fmt.Errorf("open the stream state lock %s: %w", filepath.Join(dir.Name(), name), err)
	}
	writeHolder(f, holder)
	return f, nil
}

// retryRename reports whether a failed rename is worth retrying: never here.
func retryRename(error) bool { return false }
