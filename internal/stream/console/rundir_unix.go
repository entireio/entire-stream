//go:build unix

package console

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"syscall"
)

// runDir is the per-user folder of the console's sockets:
// $XDG_RUNTIME_DIR/entire-stream on Linux when set, else
// <temp>/entire-stream-<uid>, created 0700 if missing. One that is a link,
// another user's, or open to others is refused (someone else may have made
// it in a shared /tmp).
func runDir() (string, error) { return openRunDir(true) }

// existingRunDir is runDir without creating it (an fs.ErrNotExist when it
// is missing): a lookup writes nothing.
func existingRunDir() (string, error) { return openRunDir(false) }

func openRunDir(create bool) (string, error) {
	dir := filepath.Join(os.TempDir(), fmt.Sprintf("entire-stream-%d", os.Getuid()))
	if x := os.Getenv("XDG_RUNTIME_DIR"); runtime.GOOS == "linux" && x != "" {
		dir = filepath.Join(x, "entire-stream")
	}
	if create {
		if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) { //nolint:gosec // the user's own temp or runtime folder, checked below
			return "", fmt.Errorf("create %s: %w", dir, err)
		}
	}
	info, err := os.Lstat(dir) //nolint:gosec // as above
	if err != nil {
		return "", fmt.Errorf("check %s: %w", dir, err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	switch {
	case !info.IsDir():
		return "", fmt.Errorf("refusing %s: not a folder (a link?); remove it", dir)
	case !ok || int(st.Uid) != os.Getuid():
		return "", fmt.Errorf("refusing %s: another user owns it; remove it", dir)
	case info.Mode().Perm()&0o077 != 0:
		return "", fmt.Errorf("refusing %s: mode %o lets others in; remove it or chmod 700 it", dir, info.Mode().Perm())
	}
	return dir, nil
}

// runDirFix is how to give runDir a shorter path: the variable it is made
// in.
func runDirFix() string {
	if runtime.GOOS == "linux" && os.Getenv("XDG_RUNTIME_DIR") != "" {
		return "set XDG_RUNTIME_DIR to a shorter folder (as /run/user/" + strconv.Itoa(os.Getuid()) + ")"
	}
	return "set TMPDIR to a shorter folder (TMPDIR=/tmp)"
}

// restrictSocket makes the socket file this user's only (0600).
func restrictSocket(socket string) error { return os.Chmod(socket, 0o600) } //nolint:wrapcheck // the caller names socket
