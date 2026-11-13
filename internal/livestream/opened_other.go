//go:build !(darwin || dragonfly || freebsd || linux || netbsd || openbsd)

package livestream

import (
	"fmt"
	"os"
)

// checkOpened checks that f, just opened as name in dir, is the regular file
// at name now. Without O_NOFOLLOW (Windows), the open follows a link put at
// name between openFile's Lstat and the open (to another file of dir: os.Root
// refuses one that leaves it); f is then that file, not name's.
func checkOpened(dir *os.Root, name string, f *os.File) error {
	at, err := dir.Lstat(name)
	if err != nil {
		return err //nolint:wrapcheck // the callers say which file
	}
	opened, err := f.Stat()
	if err != nil {
		return err //nolint:wrapcheck // the callers say which file
	}
	if !at.Mode().IsRegular() || !os.SameFile(at, opened) {
		return fmt.Errorf("%s: %w", name, errNotRegular)
	}
	return nil
}
