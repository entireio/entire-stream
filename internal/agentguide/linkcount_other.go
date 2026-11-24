//go:build !unix

package agentguide

import "io/fs"

// linkCount is info's number of hard links, when the system says: this one
// doesn't (in its FileInfo), so a hard link outside the pair goes unseen.
func linkCount(fs.FileInfo) (uint64, bool) { return 0, false }
