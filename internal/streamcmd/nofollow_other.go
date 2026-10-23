//go:build !unix

package streamcmd

// noFollow is not available here; os.Root still refuses links that leave
// the directory, and openLog refuses an existing link.
const noFollow = 0
