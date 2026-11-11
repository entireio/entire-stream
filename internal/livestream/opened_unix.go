//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package livestream

import "os"

// checkOpened has nothing to check here: openFile opens with O_NOFOLLOW,
// so a link put at name after its Lstat fails the open itself.
func checkOpened(*os.Root, string, *os.File) error { return nil }
