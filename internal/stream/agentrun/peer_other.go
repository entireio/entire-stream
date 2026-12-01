//go:build !linux && !darwin

package agentrun

import (
	"net"
	"os"
)

// peerUID is this user's ID: where the peer can't be asked, the per-user
// folder (0700, or the user's own temp folder's ACL on Windows) is the
// guard.
func peerUID(net.Conn) (int, error) { return os.Getuid(), nil } //nolint:unused // the host process accepts with it
