package agentrun

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"unsafe"

	"golang.org/x/sys/windows"
)

// RunDir is the per-user folder of the console's sockets and registry:
// entire-stream in the user's temp folder, created with a protected DACL
// (ownerOnlySDDL) that lets in only this user and SYSTEM; the sockets,
// locks and registry entries made in it inherit that. One that is a link,
// another user's, or open to anyone else is refused (TEMP may be a shared
// folder someone else made it in first). Windows' AF_UNIX checks the
// socket file's DACL on connect, as Unix checks its mode.
func RunDir() (string, error) {
	me, err := currentUserSID()
	if err != nil {
		return "", fmt.Errorf("find this user: %w", err)
	}
	dir := filepath.Join(os.TempDir(), "entire-stream")
	if err := createPrivateDir(dir, me); err != nil && !errors.Is(err, windows.ERROR_ALREADY_EXISTS) {
		return "", fmt.Errorf("create %s: %w", dir, err)
	}
	if err := checkPrivate(dir, me, true); err != nil {
		return "", fmt.Errorf("refusing %s: %w; remove it", dir, err)
	}
	return dir, nil
}

// ownerOnlySDDL is a security descriptor owned by user, whose protected
// DACL (P: no inherited entries) gives user and SYSTEM full access, to
// the folder and, inherited (OICI), to what is made in it.
func ownerOnlySDDL(user *windows.SID) string {
	return fmt.Sprintf("O:%sD:P(A;OICI;FA;;;%s)(A;OICI;FA;;;SY)", user, user)
}

// createPrivateDir creates dir with ownerOnlySDDL's DACL from the start:
// no moment open to others.
func createPrivateDir(dir string, me *windows.SID) error {
	sd, err := windows.SecurityDescriptorFromString(ownerOnlySDDL(me))
	if err != nil {
		return fmt.Errorf("build the folder's DACL: %w", err)
	}
	p, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return err //nolint:wrapcheck // the caller names dir
	}
	sa := &windows.SecurityAttributes{Length: uint32(unsafe.Sizeof(windows.SecurityAttributes{})), SecurityDescriptor: sd}
	return windows.CreateDirectory(p, sa) //nolint:wrapcheck // as above
}

// openNoFollow opens path itself, never what a link or junction there
// points to, with access.
func openNoFollow(path string, access uint32) (windows.Handle, error) {
	p, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return windows.InvalidHandle, err //nolint:wrapcheck // the caller names path
	}
	return windows.CreateFile(p, access, //nolint:wrapcheck // as above
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil, windows.OPEN_EXISTING,
		windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
}

// checkPrivate checks that path (a folder when dir, else a socket) is
// me's, with a protected DACL that lets in only me and SYSTEM. A link or
// junction is refused as a folder; a socket is itself a reparse point.
func checkPrivate(path string, me *windows.SID, dir bool) error {
	h, err := openNoFollow(path, windows.READ_CONTROL)
	if err != nil {
		return fmt.Errorf("open: %w", err)
	}
	defer windows.CloseHandle(h) //nolint:errcheck // read only
	if dir {
		var fi windows.ByHandleFileInformation
		if err := windows.GetFileInformationByHandle(h, &fi); err != nil {
			return fmt.Errorf("check its kind: %w", err)
		}
		if fi.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY == 0 || fi.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
			return errors.New("not a folder (a link?)")
		}
	}
	sd, err := windows.GetSecurityInfo(h, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return fmt.Errorf("read its security: %w", err)
	}
	return ownerOnly(sd, me)
}

// ownerOnly checks that sd is me's and lets in only me and SYSTEM, with a
// protected DACL (no entry a parent gains later reaches it). Anything it
// can't read is refused.
func ownerOnly(sd *windows.SECURITY_DESCRIPTOR, me *windows.SID) error {
	owner, _, err := sd.Owner()
	if err != nil || owner == nil {
		return fmt.Errorf("no owner (%w)", err)
	}
	if !owner.Equals(me) {
		return fmt.Errorf("another user (%s) owns it", owner)
	}
	control, _, err := sd.Control()
	if err != nil {
		return fmt.Errorf("read its control: %w", err)
	}
	if control&windows.SE_DACL_PROTECTED == 0 {
		return errors.New("its DACL inherits its parent's entries")
	}
	dacl, _, err := sd.DACL()
	if err != nil || dacl == nil {
		return fmt.Errorf("no DACL, open to everyone (%w)", err)
	}
	system, err := windows.CreateWellKnownSid(windows.WinLocalSystemSid)
	if err != nil {
		return fmt.Errorf("find SYSTEM: %w", err)
	}
	for i := range uint32(dacl.AceCount) {
		var ace *windows.ACCESS_ALLOWED_ACE
		if err := windows.GetAce(dacl, i, &ace); err != nil {
			return fmt.Errorf("read its DACL: %w", err)
		}
		switch ace.Header.AceType {
		case windows.ACCESS_DENIED_ACE_TYPE: // only takes away
		case windows.ACCESS_ALLOWED_ACE_TYPE:
			sid := (*windows.SID)(unsafe.Pointer(&ace.SidStart)) //nolint:gosec // the ACE's SID starts at SidStart
			if !sid.Equals(me) && !sid.Equals(system) {
				return fmt.Errorf("its DACL lets %s in", sid)
			}
		default:
			return fmt.Errorf("its DACL has an entry of type %d", ace.Header.AceType)
		}
	}
	return nil
}

// restrictSocket gives the socket file ownerOnlySDDL's owner and DACL (it
// inherited the DACL from RunDir already; this holds it whatever the
// folder's) and checks them.
func restrictSocket(socket string) error {
	me, err := currentUserSID()
	if err != nil {
		return fmt.Errorf("find this user: %w", err)
	}
	sd, err := windows.SecurityDescriptorFromString(ownerOnlySDDL(me))
	if err != nil {
		return fmt.Errorf("build the socket's DACL: %w", err)
	}
	dacl, _, err := sd.DACL()
	if err != nil {
		return fmt.Errorf("build the socket's DACL: %w", err)
	}
	h, err := openNoFollow(socket, windows.READ_CONTROL|windows.WRITE_DAC|windows.WRITE_OWNER)
	if err != nil {
		return fmt.Errorf("open the socket: %w", err)
	}
	err = windows.SetSecurityInfo(h, windows.SE_FILE_OBJECT,
		windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION,
		me, nil, dacl, nil)
	_ = windows.CloseHandle(h) //nolint:errcheck // the DACL is set or not already
	if err != nil {
		return fmt.Errorf("set the socket's DACL: %w", err)
	}
	if err := checkPrivate(socket, me, false); err != nil {
		return fmt.Errorf("check the socket's DACL: %w", err)
	}
	return nil
}

// currentUserSID is the user this process runs as.
func currentUserSID() (*windows.SID, error) {
	u, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return nil, err //nolint:wrapcheck // the callers say what for
	}
	return u.User.Sid, nil
}
