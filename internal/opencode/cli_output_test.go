package opencode

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// goosWindows is runtime.GOOS on Windows, where an open file can't be
// removed.
const goosWindows = "windows"

// outputs is the output files in repo's folder of the session logs.
func outputs(t *testing.T, repo string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(append([]string{repo}, logDir...)...))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), outputPrefix) {
			names = append(names, e.Name())
		}
	}
	return names
}

// An opencode run's output, unredacted session content, goes to a file of
// this user's only, in the checkout's folder of the session logs, never
// the system's temporary folder: removed from its folder at once where an
// open file can be (Unix; Windows too when the file system allows it), and
// in any case when the run ends.
func TestOutputFileStaysInTheCheckout(t *testing.T) {
	repo := t.TempDir()
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	t.Setenv("TMP", tmp)
	t.Setenv("TEMP", tmp)
	f, remove, err := outputFile(repo)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("session content"); err != nil {
		t.Fatal(err)
	}
	if left, _ := os.ReadDir(tmp); len(left) != 0 { //nolint:errcheck // empty when unreadable
		t.Errorf("the system's temporary folder holds %v", left)
	}
	got := outputs(t, repo)
	if runtime.GOOS == goosWindows {
		// Removing an open file works on Windows when it was opened with
		// delete sharing, as Go's os package opens files (seen on CI's
		// runners); where it doesn't, the file stays until the run ends.
		if len(got) > 1 {
			t.Errorf("the output files while it runs: %v, want at most one", got)
		}
	} else {
		if len(got) != 0 {
			t.Errorf("the output file is in its folder: %v", got)
		}
		info, err := f.Stat()
		if err != nil {
			t.Fatal(err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Errorf("its mode is %v, want 0600", perm)
		}
	}
	remove()
	if got := outputs(t, repo); len(got) != 0 {
		t.Errorf("the output files after the run: %v", got)
	}
}

// The output files an earlier process left (on Windows, when it died during
// a run) are removed; the files a run may still use, and every other file
// of the folder, are not.
func TestRemoveStaleOutputs(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	dir, err := openLogDir(repo, "")
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	folder := filepath.Join(append([]string{repo}, logDir...)...)
	old := time.Now().Add(-time.Hour)
	files := map[string]bool{ // kept?
		outputPrefix + "1-left":  false,
		outputPrefix + "2-using": true,
		logName(testID):          true,
		"other-file":             true,
	}
	for name := range files {
		path := filepath.Join(folder, name)
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if name != outputPrefix+"2-using" {
			if err := os.Chtimes(path, old, old); err != nil {
				t.Fatal(err)
			}
		}
	}
	removeStaleOutputs(dir, time.Now().Add(-staleOutput))
	for name, kept := range files {
		_, err := os.Stat(filepath.Join(folder, name))
		if got := err == nil; got != kept {
			t.Errorf("%s: kept %v, want %v", name, got, kept)
		}
	}
}
