package console

import (
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"
)

// The console's per-user folder (runDir) holds the hosts' sockets. It
// can't be the checkout's state folder: a socket's path is at most 104
// bytes on macOS, 108 on Linux.

// socketPath is session id's socket in the per-user folder dir.
func socketPath(dir, id string) string {
	sum := sha256.Sum256([]byte(id))
	return filepath.Join(dir, hex.EncodeToString(sum[:6])+".sock")
}
