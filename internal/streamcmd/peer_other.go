//go:build !linux && !darwin

package streamcmd

import "syscall"

// peerUID can't name a unix socket's peer here: the socket folder's mode
// (only this user can open it) is the check.
func peerUID(syscall.RawConn) (int, error) { return 0, errNoPeerCred }
