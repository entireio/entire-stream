//go:build linux || darwin

package agentrun

import (
	"fmt"
	"net"
	"os"
)

// peerIsThisUser returns nil when the process at the other end of conn
// runs as this user (peerUID).
func peerIsThisUser(conn net.Conn) error {
	uid, err := peerUID(conn)
	if err != nil {
		return fmt.Errorf("ask the socket for its peer: %w", err)
	}
	if uid != os.Getuid() {
		return fmt.Errorf("uid %d, not %d", uid, os.Getuid())
	}
	return nil
}
