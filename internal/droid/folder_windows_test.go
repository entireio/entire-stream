package droid

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// folderNameCases are working directories and their session folders, by
// Droid's rule and the Entire CLI's. The first is what Droid 1.5.0 wrote on
// Windows Server 2025 for a checkout in the temp folder.
var folderNameCases = []struct{ dir, droid, cli string }{
	{
		`C:\Users\victor\AppData\Local\Temp\2\claude-1\checkout-droid`,
		"-C-Users-victor-AppData-Local-Temp-2-claude-1-checkout-droid",
		"C--Users-victor-AppData-Local-Temp-2-claude-1-checkout-droid",
	},
	{`c:\my.repo_x\`, "-c-my.repo_x", "c--my-repo-x-"},
	{`D:/a//b\c`, "-D-a-b-c", "D--a--b-c"},
	{`\\server\share\repo`, "--server-share-repo", "--server-share-repo"},
}

// shortPath is dir's 8.3 short form, or dir when the volume has none.
func shortPath(t *testing.T, dir string) string {
	t.Helper()
	long, err := syscall.UTF16PtrFromString(dir)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]uint16, syscall.MAX_LONG_PATH)
	n, err := syscall.GetShortPathName(long, &buf[0], uint32(len(buf)))
	if err != nil || n == 0 || int(n) > len(buf) {
		t.Fatalf("GetShortPathName(%s) = %d, %v", dir, n, err)
	}
	return syscall.UTF16ToString(buf[:n])
}

// Droid launched in a folder entered by its short name names its session
// folder after that name, as GetCurrentDirectory (and os.Getwd) report it,
// not after the long name filepath.EvalSymlinks expands it to.
func TestLatestInAFolderEnteredByItsShortName(t *testing.T) {
	t.Parallel()
	parent, home := realDir(t), t.TempDir()
	long := filepath.Join(parent, "a long checkout name")
	if err := os.Mkdir(long, 0o700); err != nil {
		t.Fatal(err)
	}
	repo := shortPath(t, long)
	if repo == long {
		t.Skip("the volume makes no 8.3 short names")
	}
	want := writeSession(t, home, "", repo, "short", "", time.Now())
	s, err := Latest(Config{Repo: repo, Home: home}, repo)
	if err != nil || s.ID != "short" || s.File != want {
		t.Fatalf("Latest = %+v, %v; want the session in %s", s, err, folderName(repo))
	}
}

// linkedCWD is the cwd Droid reports when launched through link, a link to
// repo: GetCurrentDirectory keeps the link.
func linkedCWD(link, _ string) string { return link }

// Droid launched from a cwd typed in other case (cd c:\users\...) names its
// folder in that case, and later runs typed otherwise write into the same
// folder (NTFS ignores case): its sessions are the checkout's.
func TestListFindsAFolderNamedInOtherCase(t *testing.T) {
	t.Parallel()
	repo, home := realDir(t), t.TempDir()
	typed := strings.ToLower(repo)
	if typed == repo {
		typed = strings.ToUpper(repo)
	}
	writeSession(t, home, "", typed, "lower", "", time.Now())
	got, err := List(Config{Repo: repo, Home: home})
	if err != nil || len(got) != 1 || got[0].ID != "lower" {
		t.Fatalf("List = %+v, %v; want the session in %s", got, err, folderName(typed))
	}
}
