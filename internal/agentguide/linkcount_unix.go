//go:build unix

package agentguide

import (
	"io/fs"
	"syscall"
)

// linkCount is info's number of hard links, when the system says.
func linkCount(info fs.FileInfo) (uint64, bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, false
	}
	return uint64(st.Nlink), true
}
