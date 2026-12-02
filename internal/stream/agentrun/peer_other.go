//go:build !linux && !darwin && !windows

package agentrun

import "net"

// peerIsThisUser can't ask the peer here: the per-user folder (0700) is
// the guard. No release is built for these systems.
func peerIsThisUser(net.Conn) error { return nil }
