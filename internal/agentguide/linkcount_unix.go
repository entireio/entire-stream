//go:build unix

package agentguide

import (
	"io/fs"
	"os"
	"syscall"
)

// linkCount is the number of hard links of name (in root, info its Lstat),
// when the system says.
func linkCount(_ *os.Root, _ string, info fs.FileInfo) (uint64, bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, false
	}
	return widen(st.Nlink), true
}

// widen is n as a uint64: Stat_t.Nlink is a uint16, uint32 or uint64
// depending on the system.
func widen[T ~uint16 | ~uint32 | ~uint64](n T) uint64 { return uint64(n) }
