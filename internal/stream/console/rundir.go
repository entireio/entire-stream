package console

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"syscall"
)

// The console's per-user folder (runDir) holds the hosts' sockets. It
// can't be the checkout's state folder: a socket's path is at most 104
// bytes on macOS, 108 on Linux.

// socketPath is session id's socket in the per-user folder dir.
func socketPath(dir, id string) string {
	sum := sha256.Sum256([]byte(id))
	return filepath.Join(dir, hex.EncodeToString(sum[:6])+".sock")
}

// maxSocketPath is the longest socket path this system binds: sun_path's
// size less its ending NUL (103 bytes on macOS, 107 on Linux and Windows).
var maxSocketPath = len(syscall.RawSockaddrUnix{}.Path) - 1

// checkSocketPath refuses a socket path too long to bind, naming its folder
// and how to choose a shorter one (runDirFix), where binding would only
// say "invalid argument".
func checkSocketPath(socket string) error {
	if len(socket) <= maxSocketPath {
		return nil
	}
	return fmt.Errorf("the console's socket path is too long: %s is %d bytes, over the %d this system allows, as its folder %s is deep; %s, then try again",
		socket, len(socket), maxSocketPath, filepath.Dir(socket), runDirFix())
}
