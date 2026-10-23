//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package livestream

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// noFollow makes opening a symbolic link fail instead of following it.
const noFollow = syscall.O_NOFOLLOW

// lockFile opens name in dir and takes an exclusive, non-blocking flock on
// it. The lock lasts until the file is closed or the process exits, so a
// crashed observer never leaves the checkout locked.
func lockFile(dir *os.Root, name string) (*os.File, error) {
	path := filepath.Join(dir.Name(), name)
	f, err := openFile(dir, name, os.O_RDWR|os.O_CREATE)
	if err != nil {
		return nil, fmt.Errorf("open the stream state lock %s: %w", path, err)
	}
	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	if err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("%w: %s", ErrStateLocked, path)
		}
		return nil, fmt.Errorf("lock the stream state %s: %w", path, err)
	}
	return f, nil
}
