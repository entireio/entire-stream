//go:build !unix

package streamcmd

import "io/fs"

// ownedByMe can't tell the owner here: no file is taken as this user's, so
// the heads-up socket is never used.
func ownedByMe(fs.FileInfo) bool { return false }
