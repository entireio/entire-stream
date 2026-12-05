//go:build unix && !linux && !darwin

package console

import (
	"net"
	"testing"
)

// On a system with no peer check the console is refused, and a socket, were
// one made, lets nobody in.
func TestNoPeerCheckRefusesTheConsole(t *testing.T) {
	if err := Supported(); err == nil {
		t.Fatal("Supported() = nil on a system with no peer check")
	}
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	if err := peerIsThisUser(a); err == nil {
		t.Fatal("peerIsThisUser let a peer in with no check")
	}
}
