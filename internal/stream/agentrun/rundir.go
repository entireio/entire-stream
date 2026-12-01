package agentrun

import (
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"
)

// The console's per-user folder (RunDir) holds the hosts' sockets and
// their registry. It can't be the checkout's state folder: a socket's
// path is at most 104 bytes on macOS, 108 on Linux.

// SocketPath is session id's socket in the per-user folder dir.
func SocketPath(dir, id string) string {
	sum := sha256.Sum256([]byte(id))
	return filepath.Join(dir, hex.EncodeToString(sum[:6])+".sock")
}
