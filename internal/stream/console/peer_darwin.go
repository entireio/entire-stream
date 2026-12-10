package console

import (
	"errors"
	"net"

	"golang.org/x/sys/unix"
)

// peerUID is the user ID of the process at the other end of conn
// (LOCAL_PEERCRED).
func peerUID(conn net.Conn) (int, error) {
	uc, ok := conn.(*net.UnixConn)
	if !ok {
		return -1, errors.New("not a unix socket")
	}
	raw, err := uc.SyscallConn()
	if err != nil {
		return -1, err //nolint:wrapcheck // the caller says what failed
	}
	uid, cerr := -1, error(nil)
	err = raw.Control(func(fd uintptr) {
		cred, e := unix.GetsockoptXucred(int(fd), unix.SOL_LOCAL, unix.LOCAL_PEERCRED)
		if e != nil {
			cerr = e
			return
		}
		uid = int(cred.Uid)
	})
	return uid, errors.Join(err, cerr)
}
