//go:build !linux && !darwin

package streamcmd

import "syscall"

// peerCredentials: this system can't name a unix socket's peer, so the
// heads-up socket is never used here (it fails closed: the agent isn't
// told, people still are).
const peerCredentials = false

// peerUID can't name a unix socket's peer here.
func peerUID(syscall.RawConn) (int, error) { return 0, errNoPeerCred }
