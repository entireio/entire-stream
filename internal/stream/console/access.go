package console

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
)

// The logic of the Windows owner checks (rundir_windows.go,
// peer_windows.go), apart from the Windows calls that feed it, so every
// platform's tests run it.

// runDirName is a user's folder in the shared temp folder: entire-stream
// and the first 8 hex digits of the SHA-256 of the user's SID, so each user
// makes and owns a folder of their own (one name for all would be the first
// user's, refused to every other).
func runDirName(userSID string) string {
	sum := sha256.Sum256([]byte(userSID))
	return "entire-stream-" + hex.EncodeToString(sum[:4])
}

// errAnotherUser is a security descriptor owned by someone else: another
// user, or a group (the Administrators group, which owns what an elevated
// process makes without naming an owner).
var errAnotherUser = errors.New("not this user's")

// systemSID is SYSTEM's SID (WinLocalSystemSid).
const systemSID = "S-1-5-18"

// administratorsSID is the local Administrators group's SID
// (BUILTIN\Administrators, WinBuiltinAdministratorsSid): the default owner
// of what an elevated process makes. The console names its folder's and
// socket's owner (this user) itself, so an elevated run's are this user's
// too; a folder the Administrators group owns was made by another program,
// elevated, and any administrator may have made it: it is refused, as
// another user's is, saying who owns it.
const administratorsSID = "S-1-5-32-544"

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
	switch {
	case owner == administratorsSID:
		return fmt.Errorf("%w: the Administrators group (%s) owns it (an elevated program made it)", errAnotherUser, owner)
	case owner != me:
		return fmt.Errorf("%w: another user (%s) owns it", errAnotherUser, owner)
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

// sameUser compares a peer's user (a SID) with this process's: the peer
// check's decision, apart from the calls that learn them.
func sameUser(peer, me string) error {
	if peer == "" || peer != me {
		return fmt.Errorf("it runs as %s, not %s", peer, me)
	}
	return nil
}

// peerProcess refuses a peer process ID of 0: the out buffer of
// SIO_AF_UNIX_GETPEERPID starts as 0, so 0 is a socket that named no peer.
func peerProcess(pid uint32) error {
	if pid == 0 {
		return errors.New("the socket named no peer process")
	}
	return nil
}
