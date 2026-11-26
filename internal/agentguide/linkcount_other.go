//go:build !unix && !windows

package agentguide

import (
	"io/fs"
	"os"
)

// linkCount is the number of hard links of name, when the system says:
// this one doesn't, so a hard link outside the pair goes unseen.
func linkCount(*os.Root, string, fs.FileInfo) (uint64, bool) { return 0, false }
