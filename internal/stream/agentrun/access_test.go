package agentrun

import (
	"strings"
	"testing"
)

// The Windows owner checks' logic, on every platform (the Windows tests
// run it against real folders and sockets).

const (
	testMe    = "S-1-5-21-1004336348-1177238915-682003330-1001"
	testOther = "S-1-5-21-1004336348-1177238915-682003330-1002"
)

func TestOwnerOnlySDDL(t *testing.T) {
	t.Parallel()
	want := "O:" + testMe + "D:P(A;OICI;FA;;;" + testMe + ")(A;OICI;FA;;;SY)"
	if got := ownerOnlySDDL(testMe); got != want {
		t.Fatalf("ownerOnlySDDL = %q, want %q", got, want)
	}
}

func TestOwnerOnlyACL(t *testing.T) {
	t.Parallel()
	mine := []aclEntry{{kind: aceAllowed, sid: testMe}, {kind: aceAllowed, sid: systemSID}}
	for _, tt := range []struct {
		name      string
		owner     string
		protected bool
		dacl      []aclEntry
		refused   string // "" when accepted
	}{
		{"me and SYSTEM", testMe, true, mine, ""},
		{"a deny only takes away", testMe, true, append(mine, aclEntry{kind: aceDenied, sid: testOther}), ""},
		{"empty DACL: nobody", testMe, true, []aclEntry{}, ""},
		{"no owner", "", true, mine, "no owner"},
		{"another owner", testOther, true, mine, "another user (" + testOther + ") owns it"},
		{"inherits", testMe, false, mine, "inherits its parent's entries"},
		{"no DACL", testMe, true, nil, "no DACL, open to everyone"},
		{"another user let in", testMe, true, append(mine, aclEntry{kind: aceAllowed, sid: testOther}), "lets " + testOther + " in"},
		{"Everyone let in", testMe, true, append(mine, aclEntry{kind: aceAllowed, sid: "S-1-1-0"}), "lets S-1-1-0 in"},
		{"another entry type", testMe, true, append(mine, aclEntry{kind: aceOther, typ: 2}), "an entry of type 2"},
	} {
		err := ownerOnlyACL(tt.owner, testMe, tt.protected, tt.dacl)
		switch {
		case tt.refused == "" && err != nil:
			t.Errorf("%s: refused: %v", tt.name, err)
		case tt.refused != "" && (err == nil || !strings.Contains(err.Error(), tt.refused)):
			t.Errorf("%s: %v, want refused with %q", tt.name, err, tt.refused)
		}
	}
}

// SIO_AF_UNIX_GETPEERPID's pid 0 is a socket that named no peer: refused,
// whatever byte count the ioctl gave.
func TestPeerProcessZeroIsRefused(t *testing.T) {
	t.Parallel()
	if err := peerProcess(0); err == nil {
		t.Fatal("pid 0 accepted")
	}
	if err := peerProcess(4242); err != nil {
		t.Fatalf("pid 4242 refused: %v", err)
	}
}
