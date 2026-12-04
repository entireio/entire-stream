package console

import (
	"os"
	"strings"
	"testing"
)

// The Windows owner checks' decisions, on every platform.

func TestOwnerOnlyACL(t *testing.T) {
	t.Parallel()
	const me, other = "S-1-5-21-1-2-3-1001", "S-1-5-21-1-2-3-1002"
	allowed := func(sid string) aclEntry { return aclEntry{kind: aceAllowed, sid: sid} }
	for _, tc := range []struct {
		name      string
		owner     string
		protected bool
		dacl      []aclEntry
		refused   string // "" when accepted
	}{
		{"me and SYSTEM", me, true, []aclEntry{allowed(me), allowed(systemSID)}, ""},
		{"a deny only takes away", me, true, []aclEntry{{kind: aceDenied, sid: other}, allowed(me)}, ""},
		{"no owner", "", true, []aclEntry{allowed(me)}, "no owner"},
		{"another owner", other, true, []aclEntry{allowed(me)}, "not this user's: another user (" + other + ") owns it"},
		{"the Administrators group's", administratorsSID, true, []aclEntry{allowed(me)}, "not this user's: the Administrators group (S-1-5-32-544) owns it"},
		{"inherits its parent's", me, false, []aclEntry{allowed(me)}, "inherits"},
		{"no DACL is open to all", me, true, nil, "no DACL"},
		{"another user let in", me, true, []aclEntry{allowed(me), allowed(other)}, "lets " + other},
		{"an entry of another kind", me, true, []aclEntry{{kind: aceOther, typ: 7}}, "type 7"},
	} {
		err := ownerOnlyACL(tc.owner, me, tc.protected, tc.dacl)
		switch {
		case tc.refused == "" && err != nil:
			t.Errorf("%s: refused: %v", tc.name, err)
		case tc.refused != "" && (err == nil || !strings.Contains(err.Error(), tc.refused)):
			t.Errorf("%s: %v, want a refusal with %q", tc.name, err, tc.refused)
		}
	}
	if got, want := ownerOnlySDDL(me), "O:"+me+"D:P(A;OICI;FA;;;"+me+")(A;OICI;FA;;;SY)"; got != want {
		t.Errorf("ownerOnlySDDL = %s, want %s", got, want)
	}
}

// Each user's folder has a name of its own: one shared TEMP holds them all,
// and the first user's folder must not lock the others out.
func TestRunDirNamePerUser(t *testing.T) {
	t.Parallel()
	a, b := runDirName("S-1-5-21-1-2-3-1001"), runDirName("S-1-5-21-1-2-3-1002")
	if a == b {
		t.Fatalf("both users get %s", a)
	}
	if a != runDirName("S-1-5-21-1-2-3-1001") {
		t.Fatal("a user's name changes")
	}
	if !strings.HasPrefix(a, "entire-stream-") || len(a) != len("entire-stream-")+8 {
		t.Fatalf("name %q, want entire-stream- and 8 hex digits", a)
	}
}

func TestPeerChecks(t *testing.T) {
	t.Parallel()
	if peerProcess(0) == nil {
		t.Error("a peer pid of 0 (none named) was taken")
	}
	if err := peerProcess(4242); err != nil {
		t.Error(err)
	}
	if err := sameUser("S-1-5-21-1", "S-1-5-21-1"); err != nil {
		t.Error(err)
	}
	for _, peer := range []string{"S-1-5-21-2", ""} {
		if sameUser(peer, "S-1-5-21-1") == nil {
			t.Errorf("peer %q taken for this user", peer)
		}
	}
}

// A host's stdin is its start's: it ends when the command closes it before
// a terminal attached; once the command wrote that it attached, closing is
// the command leaving, which the host outlives.
func TestWatchStartPipe(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		input   string
		wantEnd bool
	}{
		{"closed before the attach", "", true},
		{"attached, then closed", string(attachedByte), false},
	} {
		signals := make(chan os.Signal, 1)
		watchStartPipe(strings.NewReader(tc.input), signals)
		select {
		case sig := <-signals:
			if !tc.wantEnd || sig.String() == "" {
				t.Errorf("%s: ended the host (%v)", tc.name, sig)
			}
		default:
			if tc.wantEnd {
				t.Errorf("%s: did not end the host", tc.name)
			}
		}
	}
}
