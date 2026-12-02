package agentrun

import (
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

// shortTMP points the temp folder at a fresh short one (t.TempDir's
// paths are too long for a socket's) and returns it.
func shortTMP(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "es") //nolint:usetesting // t.TempDir's paths are too long for a socket
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	t.Setenv("TMP", dir)
	t.Setenv("TEMP", dir)
	return dir
}

func thisUser(t *testing.T) *windows.SID {
	t.Helper()
	me, err := currentUserSID()
	if err != nil {
		t.Fatal(err)
	}
	return me
}

// security reads path's own owner and DACL (never a link's target): the
// owner, whether the DACL is protected, and the SIDs its entries allow.
func security(t *testing.T, path string) (owner string, protected bool, allowed []string) {
	t.Helper()
	h, err := openNoFollow(path, windows.READ_CONTROL)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer windows.CloseHandle(h) //nolint:errcheck // read only
	sd, err := windows.GetSecurityInfo(h, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		t.Fatal(err)
	}
	o, _, err := sd.Owner()
	if err != nil {
		t.Fatal(err)
	}
	control, _, err := sd.Control()
	if err != nil {
		t.Fatal(err)
	}
	dacl, _, err := sd.DACL()
	if err != nil || dacl == nil {
		t.Fatalf("%s has no DACL: %v", path, err)
	}
	for i := range uint32(dacl.AceCount) {
		var ace *windows.ACCESS_ALLOWED_ACE
		if err := windows.GetAce(dacl, i, &ace); err != nil {
			t.Fatal(err)
		}
		if ace.Header.AceType != windows.ACCESS_ALLOWED_ACE_TYPE {
			t.Fatalf("%s: an entry of type %d", path, ace.Header.AceType)
		}
		allowed = append(allowed, (*windows.SID)(unsafe.Pointer(&ace.SidStart)).String())
	}
	slices.Sort(allowed)
	return o.String(), control&windows.SE_DACL_PROTECTED != 0, slices.Compact(allowed)
}

// ownerOnlySIDs is this user and SYSTEM, sorted as security sorts them.
func ownerOnlySIDs(me *windows.SID) []string {
	s := []string{me.String(), "S-1-5-18"}
	slices.Sort(s)
	return s
}

// The folder is this user's, with a protected DACL that lets in only this
// user and SYSTEM, and what is made in it inherits that.
func TestRunDirIsOwnerOnly(t *testing.T) {
	base := shortTMP(t)
	me := thisUser(t)
	dir, err := RunDir()
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(base, "entire-stream"); dir != want {
		t.Fatalf("dir %s, want %s", dir, want)
	}
	owner, protected, allowed := security(t, dir)
	if owner != me.String() || !protected || !slices.Equal(allowed, ownerOnlySIDs(me)) {
		t.Fatalf("%s: owner %s, protected %v, allows %v; want %s, protected, %v", dir, owner, protected, allowed, me, ownerOnlySIDs(me))
	}
	if _, err := RunDir(); err != nil { // the second time, it exists
		t.Fatalf("again: %v", err)
	}
	file := filepath.Join(dir, "x.json")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, allowed := security(t, file); !slices.Equal(allowed, ownerOnlySIDs(me)) {
		t.Fatalf("a file in it allows %v", allowed)
	}
}

// makeDir creates path with the security descriptor sddl (%s is this
// user's SID), or skips the test when Windows won't (an owner this
// account can't give).
func makeDir(t *testing.T, path, sddl string) {
	t.Helper()
	sd, err := windows.SecurityDescriptorFromString(strings.ReplaceAll(sddl, "%s", thisUser(t).String()))
	if err != nil {
		t.Fatal(err)
	}
	p, err := windows.UTF16PtrFromString(path)
	if err != nil {
		t.Fatal(err)
	}
	sa := &windows.SecurityAttributes{Length: uint32(unsafe.Sizeof(windows.SecurityAttributes{})), SecurityDescriptor: sd}
	if err := windows.CreateDirectory(p, sa); err != nil {
		t.Skipf("create %s with %s: %v", path, sddl, err)
	}
}

// Someone else may have made the folder first in a shared TEMP: one open
// to others, inheriting its parent's entries, another's, a link or a file
// is refused.
func TestRunDirRefusesAWiderOrForeignFolder(t *testing.T) {
	cases := []struct {
		name string
		make func(t *testing.T, dir string)
	}{
		{"open to everyone", func(t *testing.T, dir string) {
			makeDir(t, dir, "O:%sD:P(A;OICI;FA;;;%s)(A;OICI;FA;;;WD)")
		}},
		{"open to the users group", func(t *testing.T, dir string) {
			makeDir(t, dir, "O:%sD:P(A;OICI;FA;;;%s)(A;OICI;FR;;;BU)")
		}},
		{"no DACL", func(t *testing.T, dir string) {
			makeDir(t, dir, "O:%sD:NO_ACCESS_CONTROL")
		}},
		{"inheriting the temp folder's", func(t *testing.T, dir string) {
			if err := os.Mkdir(dir, 0o700); err != nil {
				t.Fatal(err)
			}
		}},
		{"the administrators'", func(t *testing.T, dir string) {
			makeDir(t, dir, "O:BAD:P(A;OICI;FA;;;%s)(A;OICI;FA;;;SY)")
		}},
		{"a file", func(t *testing.T, dir string) {
			if err := os.WriteFile(dir, nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}},
		{"a link", func(t *testing.T, dir string) {
			target := filepath.Join(filepath.Dir(dir), "target")
			makeDir(t, target, "O:%sD:P(A;OICI;FA;;;%s)(A;OICI;FA;;;SY)")
			if err := os.Symlink(target, dir); err != nil {
				t.Skipf("no symlinks here: %v", err)
			}
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := filepath.Join(shortTMP(t), "entire-stream")
			c.make(t, dir)
			if _, err := RunDir(); err == nil || !strings.Contains(err.Error(), "refusing") {
				t.Fatalf("RunDir: %v", err)
			}
		})
	}
}

// The host's socket is this user's only, and both ends check the other is
// this user's: a terminal of this process's user attaches, and a
// connection that isn't a unix socket is refused (fail closed).
func TestSocketIsOwnerOnlyAndPeersAreChecked(t *testing.T) {
	shortTMP(t)
	me := thisUser(t)
	dir, err := RunDir()
	if err != nil {
		t.Fatal(err)
	}
	socket := SocketPath(dir, "s1")
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if err := restrictSocket(socket); err != nil {
		t.Fatal(err)
	}
	owner, protected, allowed := security(t, socket)
	if owner != me.String() || !protected || !slices.Equal(allowed, ownerOnlySIDs(me)) {
		t.Fatalf("%s: owner %s, protected %v, allows %v", socket, owner, protected, allowed)
	}
	attached := make(chan net.Conn, 1)
	go acceptTerminals(ln, NewStatus(io.Discard, "Claude", claudeProgram, ""), func(c net.Conn) { attached <- c })
	conn, err := dialHost(t.Context(), socket, nil) // the host's end checked
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	select {
	case c := <-attached: // the terminal's end checked
		_ = c.Close()
	case <-time.After(10 * time.Second):
		t.Fatal("the host refused a terminal of this user")
	}
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	if err := peerIsThisUser(a); err == nil {
		t.Fatal("a peer that can't be asked was accepted")
	}
}
