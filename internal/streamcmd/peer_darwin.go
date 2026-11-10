package streamcmd

import (
	"errors"
	"syscall"

	"golang.org/x/sys/unix"
)

// peerCredentials: this system names a unix socket's peer (LOCAL_PEERCRED).
const peerCredentials = true

// peerUID is the user of a unix socket's peer (LOCAL_PEERCRED).
func peerUID(rc syscall.RawConn) (int, error) {
	var cred *unix.Xucred
	var serr error
	err := rc.Control(func(fd uintptr) {
		cred, serr = unix.GetsockoptXucred(int(fd), unix.SOL_LOCAL, unix.LOCAL_PEERCRED)
	})
	if err = errors.Join(err, serr); err != nil {
		return 0, err
	}
	return int(cred.Uid), nil
}
