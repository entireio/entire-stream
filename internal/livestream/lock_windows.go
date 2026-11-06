package livestream

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"unsafe"
)

// noFollow is not available here; os.Root still refuses links that leave
// the directory, and openFile refuses an existing link.
const noFollow = 0

// LockFileEx, from kernel32 (the syscall package doesn't wrap it; this
// package uses the standard library only).
var procLockFileEx = syscall.NewLazyDLL("kernel32.dll").NewProc("LockFileEx")

const (
	lockfileFailImmediately = 0x1
	lockfileExclusiveLock   = 0x2

	errSharingViolation syscall.Errno = 32
	errLockViolation    syscall.Errno = 33
)

// lockOffsetHigh places the locked byte at 2^62, far past what the file
// holds: Windows locks are mandatory, and the holder, at the start, must
// stay readable by the client the lock refuses.
const lockOffsetHigh = 1 << 30

// lockFile opens name in dir and takes an exclusive, non-blocking lock on
// it (LockFileEx), then writes holder (who holds it) in it. The lock lasts
// until the file is closed or the process exits, so a crashed observer
// never leaves a session locked. A lock another client holds, in this
// process or another, fails with a *LockedError, with what that client
// wrote there.
func lockFile(dir *os.Root, name string, holder []byte) (*os.File, error) {
	path := filepath.Join(dir.Name(), name)
	f, err := openFile(dir, name, os.O_RDWR|os.O_CREATE)
	if err != nil {
		return nil, fmt.Errorf("open the stream state lock %s: %w", path, err)
	}
	ol := syscall.Overlapped{OffsetHigh: lockOffsetHigh}
	ok, _, errno := procLockFileEx.Call(f.Fd(), lockfileExclusiveLock|lockfileFailImmediately, 0, 1, 0, uintptr(unsafe.Pointer(&ol))) //nolint:gosec // LockFileEx reads ol during the call only
	if ok == 0 {
		defer f.Close()
		if errors.Is(errno, errLockViolation) {
			return nil, lockedBy(f, path)
		}
		return nil, fmt.Errorf("lock the stream state %s: %w", path, errno)
	}
	writeHolder(f, holder)
	return f, nil
}

// retryRename reports whether a failed rename is worth retrying: Windows
// refuses to replace a file another process has open without sharing its
// deletion (a reader using os.ReadFile, say) until it closes it.
func retryRename(err error) bool {
	return errors.Is(err, fs.ErrPermission) || errors.Is(err, errSharingViolation)
}
