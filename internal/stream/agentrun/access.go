package agentrun

import (
	"errors"
	"fmt"
)

// The logic of the Windows owner checks (rundir_windows.go,
// peer_windows.go), apart from the Windows calls that feed it, so every
// platform's tests run it.

// systemSID is SYSTEM's SID (WinLocalSystemSid).
const systemSID = "S-1-5-18"

// ownerOnlySDDL is a security descriptor owned by user (a SID), whose
// protected DACL (P: no inherited entries) gives user and SYSTEM full
// access, to the folder and, inherited (OICI), to what is made in it.
func ownerOnlySDDL(user string) string {
	return fmt.Sprintf("O:%sD:P(A;OICI;FA;;;%s)(A;OICI;FA;;;SY)", user, user)
}

// aceKind is a DACL entry's kind, as ownerOnlyACL reads it.
type aceKind int

const (
	aceAllowed aceKind = iota
	aceDenied
	aceOther // any other type: refused
)

// aclEntry is one DACL entry: its kind (its type when other) and SID.
type aclEntry struct {
	kind aceKind
	typ  uint8
	sid  string
}

// ownerOnlyACL checks a security descriptor read as owner (a SID, ""
// when it has none), whether its DACL is protected, and its entries (nil:
// no DACL, open to everyone): me's, protected, letting in only me and
// SYSTEM. A deny entry only takes away; any other kind is refused.
func ownerOnlyACL(owner, me string, protected bool, dacl []aclEntry) error {
	if owner == "" {
		return errors.New("no owner")
	}
	if owner != me {
		return fmt.Errorf("another user (%s) owns it", owner)
	}
	if !protected {
		return errors.New("its DACL inherits its parent's entries")
	}
	if dacl == nil {
		return errors.New("no DACL, open to everyone")
	}
	for _, e := range dacl {
		switch e.kind {
		case aceDenied:
		case aceAllowed:
			if e.sid != me && e.sid != systemSID {
				return fmt.Errorf("its DACL lets %s in", e.sid)
			}
		case aceOther:
			return fmt.Errorf("its DACL has an entry of type %d", e.typ)
		}
	}
	return nil
}

// peerProcess refuses a peer process ID of 0: SIO_AF_UNIX_GETPEERPID
// leaves its out buffer untouched (and its byte count at 0 even when it
// answers), so 0 is a socket that named no peer.
func peerProcess(pid uint32) error {
	if pid == 0 {
		return errors.New("the socket named no peer process")
	}
	return nil
}
