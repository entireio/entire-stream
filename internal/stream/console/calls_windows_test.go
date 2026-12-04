package console

import (
	"errors"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"unsafe"

	"golang.org/x/sys/windows"
)

// The Windows calls that feed access.go's decisions, against the real
// system (they run on Windows CI).

// checkSocketPrivate checks the socket's owner and DACL are this user's.
func checkSocketPrivate(t *testing.T, socket string) {
	t.Helper()
	me, err := currentUserSID()
	if err != nil {
		t.Fatal(err)
	}
	if err := checkPrivate(socket, me, false); err != nil {
		t.Fatalf("%s: %v", socket, err)
	}
}

// readSecurity reads path's owner and DACL as ownerOnly's input.
func readSecurity(t *testing.T, path string) *windows.SECURITY_DESCRIPTOR {
	t.Helper()
	sd, err := windows.GetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		t.Fatal(err)
	}
	return sd
}

// runDir makes a folder that is this user's, with a protected DACL that
// lets in only this user and SYSTEM, which ownerOnly reads back; it is named
// for the user.
func TestRunDirIsOwnerOnly(t *testing.T) {
	shortRunDir(t)
	dir, err := runDir()
	if err != nil {
		t.Fatal(err)
	}
	me, err := currentUserSID()
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Base(dir) != runDirName(me.String()) {
		t.Fatalf("%s is not %s", dir, runDirName(me.String()))
	}
	if err := ownerOnly(readSecurity(t, dir), me); err != nil {
		t.Fatalf("the folder runDir made: %v", err)
	}
	if again, err := runDir(); err != nil || again != dir {
		t.Fatalf("a second runDir: %s, %v", again, err)
	}
}

// A folder someone made as os.Mkdir does (it inherits its parent's DACL) is
// refused, as is one an Everyone entry was added to.
func TestRunDirRefusesAnOpenFolder(t *testing.T) {
	base := shortRunDir(t)
	me, err := currentUserSID()
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(base, runDirName(me.String()))
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	// This user's, whoever runs the test: os.Mkdir in an elevated process
	// (CI's runner) makes the Administrators group the owner, which is
	// refused first (TestRunDirRefusesAnAdministratorsFolder).
	if err := windows.SetNamedSecurityInfo(dir, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION, me, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := runDir(); err == nil || !strings.Contains(err.Error(), "inherits") {
		t.Fatalf("a plain folder: %v, want it refused for inheriting", err)
	}
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}

	if _, err := runDir(); err != nil {
		t.Fatal(err)
	}
	// Protected, but Everyone (WD) let in.
	sd, err := windows.SecurityDescriptorFromString("D:P(A;OICI;FA;;;" + me.String() + ")(A;OICI;FA;;;WD)")
	if err != nil {
		t.Fatal(err)
	}
	dacl, _, err := sd.DACL()
	if err != nil {
		t.Fatal(err)
	}
	if err := windows.SetNamedSecurityInfo(dir, windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, dacl, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := runDir(); err == nil || !strings.Contains(err.Error(), "S-1-1-0") {
		t.Fatalf("a folder Everyone may enter: %v, want it refused", err)
	}
}

// A folder the Administrators group owns (an elevated program made it
// without naming its owner), though owner-only otherwise, is refused,
// saying so; runDir in an elevated process makes its own this user's
// (TestRunDirIsOwnerOnly). Setting that owner needs an elevated process.
func TestRunDirRefusesAnAdministratorsFolder(t *testing.T) {
	base := shortRunDir(t)
	me, err := currentUserSID()
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(base, runDirName(me.String()))
	if err := createPrivateDir(dir, me); err != nil {
		t.Fatal(err)
	}
	admins, err := windows.CreateWellKnownSid(windows.WinBuiltinAdministratorsSid)
	if err != nil {
		t.Fatal(err)
	}
	if err := windows.SetNamedSecurityInfo(dir, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION, admins, nil, nil, nil); err != nil {
		t.Skipf("can't make the Administrators group its owner (not elevated?): %v", err)
	}
	_, err = runDir()
	if err == nil || !strings.Contains(err.Error(), "the Administrators group (S-1-5-32-544) owns it") {
		t.Fatalf("a folder the Administrators group owns: %v, want it refused, naming that group", err)
	}
}

// A junction in the folder's place is refused, not followed.
func TestRunDirRefusesAJunction(t *testing.T) {
	base := shortRunDir(t)
	me, err := currentUserSID()
	if err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(base, "target")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(base, runDirName(me.String()))
	if out, err := exec.Command("cmd", "/c", "mklink", "/J", link, target).CombinedOutput(); err != nil { //nolint:noctx // a test's own folders
		t.Skipf("no junction: %v: %s", err, out)
	}
	if _, err := runDir(); err == nil || !strings.Contains(err.Error(), "not a folder") {
		t.Fatalf("a junction: %v, want it refused", err)
	}
}

// A socket's lock is held by one claim at a time.
func TestClaimSocketTwice(t *testing.T) {
	dir := shortRunDir(t)
	socket := filepath.Join(dir, "s.sock")
	release, err := claimSocket(socket)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claimSocket(socket); !errors.Is(err, errSocketHeld) {
		t.Fatalf("a second claim: %v, want errSocketHeld", err)
	}
	if !socketHeld(socket) {
		t.Fatal("a claimed socket isn't held")
	}
	release()
	if socketHeld(socket) {
		t.Fatal("a released socket is held")
	}
	release, err = claimSocket(socket)
	if err != nil {
		t.Fatalf("after the release: %v", err)
	}
	release()
}

// A connection from this user's own process is accepted.
func TestPeerIsThisUser(t *testing.T) {
	socket := filepath.Join(shortRunDir(t), "p.sock")
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	dialed := make(chan net.Conn, 1)
	go func() {
		c, err := (&net.Dialer{}).DialContext(t.Context(), "unix", socket)
		if err != nil {
			t.Error(err)
			close(dialed)
			return
		}
		dialed <- c
	}()
	conn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if c, ok := <-dialed; ok {
		defer c.Close()
	}
	if err := peerIsThisUser(conn); err != nil {
		t.Fatal(err)
	}
}

// Nothing listening is a path that isn't there, and a file that isn't a
// socket.
func TestNobodyListens(t *testing.T) {
	dir := shortRunDir(t)
	plain := filepath.Join(dir, "plain")
	if err := os.WriteFile(plain, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{filepath.Join(dir, "missing.sock"), plain} {
		_, err := (&net.Dialer{}).DialContext(t.Context(), "unix", path)
		if err == nil || !nobodyListens(err) {
			t.Errorf("dial %s: %v, want nobodyListens", path, err)
		}
	}
}

// startDetached starts its child inside a job that forbids breakaway: the
// first try (CREATE_BREAKAWAY_FROM_JOB) is refused, the fresh command
// without it starts. The test runs a helper (this binary) in such a job.
func TestStartDetachedInAJobWithoutBreakaway(t *testing.T) {
	if os.Getenv("ENTIRE_STREAM_TEST_DETACH_HELPER") == "1" {
		// The helper: wait for the parent to say it is in the job, then start a child.
		_, _ = os.Stdin.Read(make([]byte, 1)) //nolint:errcheck // the parent's byte or its end
		tries := 0
		cmd, err := startDetached(func() *exec.Cmd {
			tries++
			return exec.Command(os.Args[0], "-test.run=^$") //nolint:noctx // ourselves, running no test
		})
		if err != nil {
			t.Fatalf("startDetached: %v", err)
		}
		if tries != 2 { // the breakaway start was refused, the fresh command's worked
			t.Fatalf("started after %d tries, want 2: the job should refuse breakaway", tries)
		}
		_ = cmd.Wait() //nolint:errcheck // the child runs no test
		return
	}
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer windows.CloseHandle(job) //nolint:errcheck // the job's end kills what is left
	// KILL_ON_JOB_CLOSE only: no JOB_OBJECT_LIMIT_BREAKAWAY_OK.
	info := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{
		BasicLimitInformation: windows.JOBOBJECT_BASIC_LIMIT_INFORMATION{LimitFlags: jobLimits},
	}
	if _, err := windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&info)), uint32(unsafe.Sizeof(info))); err != nil {
		t.Fatal(err)
	}
	helper := exec.Command(os.Args[0], "-test.run=^TestStartDetachedInAJobWithoutBreakaway$", "-test.v") //nolint:noctx // ourselves
	helper.Env = append(os.Environ(), "ENTIRE_STREAM_TEST_DETACH_HELPER=1")
	in, err := helper.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	helper.Stdout, helper.Stderr = &out, &out
	if err := helper.Start(); err != nil {
		t.Fatal(err)
	}
	if err := joinJob(job, helper.Process.Pid); err != nil {
		_ = helper.Process.Kill() //nolint:errcheck // stop it
		_ = helper.Wait()         //nolint:errcheck // and reap it
		t.Skipf("the helper can't join a job (it is in one that forbids that): %v", err)
	}
	_ = in.Close() // tells the helper it is in the job
	if err := helper.Wait(); err != nil {
		t.Fatalf("the helper failed: %v\n%s", err, out.String())
	}
}

// A lookup creates nothing: existingRunDir finds the per-user folder runDir
// made, and without one fails.
func TestExistingRunDirCreatesNothing(t *testing.T) {
	base := shortRunDir(t)
	if _, err := existingRunDir(); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("no folder yet: %v", err)
	}
	if entries, err := os.ReadDir(base); err != nil || len(entries) != 0 {
		t.Fatalf("the lookup made %v (%v)", entries, err)
	}
	dir, err := runDir()
	if err != nil {
		t.Fatal(err)
	}
	if found, err := existingRunDir(); err != nil || found != dir {
		t.Fatalf("existingRunDir = %s, %v; want %s", found, err, dir)
	}
}
