//go:build linux || darwin

package console

import (
	"context"
	"fmt"
	"net"
	"os"
)

// canCheckPeer: the host asks the socket who its peer is (peerUID).
const canCheckPeer = true

// peerUIDOf is the peer credential lookup the check asks: peerUID. A test
// stands in another user's process with it; nothing else sets it.
var peerUIDOf = peerUID

// peerIsThisUser returns nil when the process at the other end of conn runs
// as this user (peerUIDOf).
func peerIsThisUser(conn net.Conn) error {
	uid, err := peerUIDOf(conn)
	if err != nil {
		return fmt.Errorf("ask the socket for its peer: %w", err)
	}
	if uid != os.Getuid() {
		return fmt.Errorf("uid %d, not %d", uid, os.Getuid())
	}
	return nil
}

// dialHost connects to the host at socket, a host of this user only.
func dialHost(ctx context.Context, socket string) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", socket)
	if err != nil {
		return nil, fmt.Errorf("attach to the session host: %w", err)
	}
	if err := peerIsThisUser(conn); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("attach to the session host: can't confirm %s's host is this user's: %w; not attaching", socket, err)
	}
	return conn, nil
}
