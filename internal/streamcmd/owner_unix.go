//go:build unix

package streamcmd

import (
	"io/fs"
	"os"
	"syscall"
)

// ownedByMe reports whether this user owns the file info describes.
func ownedByMe(info fs.FileInfo) bool {
	st, ok := info.Sys().(*syscall.Stat_t)
	return ok && int(st.Uid) == os.Getuid()
}
