package console

import (
	"errors"
	"fmt"
	"net"
	"unsafe"

	"golang.org/x/sys/windows"
)

// sioAFUnixGetPeerPID is afunix.h's SIO_AF_UNIX_GETPEERPID,
// _WSAIOR(IOC_VENDOR, 256): the process ID at the other end of an AF_UNIX
// socket, as of its connect.
const sioAFUnixGetPeerPID = 0x58000100

// canCheckPeer: the host asks the socket who its peer is (its process's
// user SID).
const canCheckPeer = true

// peerIsThisUser returns nil when the process at the other end of conn
// runs as this user: its process ID (SIO_AF_UNIX_GETPEERPID), that
// process's token's user SID against ours. Anything it can't learn
// refuses the peer.
func peerIsThisUser(conn net.Conn) error {
	uc, ok := conn.(*net.UnixConn)
	if !ok {
		return errors.New("not a unix socket")
	}
	raw, err := uc.SyscallConn()
	if err != nil {
		return fmt.Errorf("ask the socket for its peer: %w", err)
	}
	var pid, n uint32
	var ierr error
	err = raw.Control(func(fd uintptr) {
		ierr = windows.WSAIoctl(windows.Handle(fd), sioAFUnixGetPeerPID, nil, 0,
			(*byte)(unsafe.Pointer(&pid)), uint32(unsafe.Sizeof(pid)), &n, nil, 0) //nolint:gosec // the ioctl's out buffer: pid, 4 bytes
	})
	if err := errors.Join(err, ierr); err != nil {
		return fmt.Errorf("ask the socket for its peer's process (SIO_AF_UNIX_GETPEERPID; Windows 10 1803 or later): %w", err)
	}
	if err := peerProcess(pid); err != nil { // pid starts as 0: 0 is no answer
		return err
	}
	peer, err := processUser(pid)
	if err != nil {
		return fmt.Errorf("find the user of the peer, process %d: %w", pid, err)
	}
	me, err := currentUserSID()
	if err != nil {
		return fmt.Errorf("find this user: %w", err)
	}
	if err := sameUser(peer.String(), me.String()); err != nil {
		return fmt.Errorf("process %d: %w", pid, err)
	}
	return nil
}

// processUser is the user SID of process pid's token.
func processUser(pid uint32) (*windows.SID, error) {
	p, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, pid)
	if err != nil {
		return nil, fmt.Errorf("open it: %w", err)
	}
	defer windows.CloseHandle(p) //nolint:errcheck // read only
	var token windows.Token
	if err := windows.OpenProcessToken(p, windows.TOKEN_QUERY, &token); err != nil {
		return nil, fmt.Errorf("open its token: %w", err)
	}
	defer token.Close()
	u, err := token.GetTokenUser()
	if err != nil {
		return nil, fmt.Errorf("read its token's user: %w", err)
	}
	return u.User.Sid, nil
}
