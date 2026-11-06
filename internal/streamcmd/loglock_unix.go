//go:build unix

package streamcmd

import (
	"errors"
	"os"
	"syscall"
)

// holdLog takes a shared flock on f, a status log opened for writing, for
// as long as it is open, so pruneLogs leaves it. It waits only while a
// prune holds the log to remove it.
func holdLog(f *os.File) error {
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_SH)
		if !errors.Is(err, syscall.EINTR) {
			return err //nolint:wrapcheck // openLog reports it with the log
		}
	}
}

// removeIdleLog removes the log name in dir, and the log moved aside, when
// no run holds it: it takes the log's flock, exclusive and without waiting,
// so a run writing the log keeps it.
func removeIdleLog(dir *os.Root, name string) {
	f, err := dir.OpenFile(name, os.O_RDONLY|noFollow, 0)
	if errors.Is(err, os.ErrNotExist) {
		_ = dir.Remove(name + ".1") //nolint:errcheck // best effort
		return
	}
	if err != nil {
		return
	}
	defer f.Close()
	if syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		return
	}
	held, err := f.Stat()
	if err != nil {
		return
	}
	if now, err := dir.Lstat(name); err != nil || !os.SameFile(held, now) {
		return // replaced since it was opened: that one may be in use
	}
	_ = dir.Remove(name)        //nolint:errcheck // best effort
	_ = dir.Remove(name + ".1") //nolint:errcheck // best effort
}
