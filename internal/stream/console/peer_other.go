//go:build unix && !linux && !darwin

package console

import (
	"context"
	"errors"
	"net"
)

// canCheckPeer is false: these systems have no peer credential check here,
// so --console is refused before anything starts (Supported).
const canCheckPeer = false

// peerIsThisUser refuses every peer: nothing here can say who it is. No host
// runs on these systems (Supported); this only keeps a socket shut should
// one ever be made.
func peerIsThisUser(net.Conn) error {
	return errors.New("can't check who connects to the socket on this system")
}

func dialHost(context.Context, string) (net.Conn, error) {
	return nil, errors.New("can't check who connects to the socket on this system")
}
