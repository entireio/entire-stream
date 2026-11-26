package agentguide

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// The Pi extension is written only when asked for, once; Remove deletes it
// with or without Pi, and the folders only when nothing else is in them.
func TestInstallWritesThePiExtensionOnlyWithPi(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	if _, err := Install(repo, Options{}); err != nil {
		t.Fatal(err)
	}
	if !missing(t, repo, ".pi") {
		t.Fatal("Install without Pi created .pi")
	}
	changes, err := Install(repo, Options{Pi: true})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := changed(changes), "created "+PiExtensionFile; got != want {
		t.Errorf("changes = %q, want %q", got, want)
	}
	if read(t, repo, PiExtensionFile) != PiExtension || !strings.HasPrefix(PiExtension, piFile.marker) {
		t.Error("the file isn't PiExtension with its marker")
	}
	if changes, err := Install(repo, Options{Pi: true}); err != nil || len(changes) != 0 {
		t.Errorf("second Install = %q, %v; want no change", changed(changes), err)
	}
	changes, err = Remove(repo, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(changed(changes), "deleted "+PiExtensionFile) || !missing(t, repo, ".pi") {
		t.Errorf("Remove = %q and left .pi: %v", changed(changes), !missing(t, repo, ".pi"))
	}
}

// Remove keeps the user's own Pi files and the folders holding them.
func TestRemoveKeepsOtherPiFiles(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	write(t, repo, ".pi/settings.json", "{}\n")
	write(t, repo, ".pi/extensions/mine.ts", "export default function () {}\n")
	if _, err := Install(repo, Options{Pi: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := Remove(repo, Options{Pi: true}); err != nil {
		t.Fatal(err)
	}
	if !missing(t, repo, PiExtensionFile) {
		t.Error("the extension is still there")
	}
	if read(t, repo, ".pi/settings.json") != "{}\n" || read(t, repo, ".pi/extensions/mine.ts") == "" {
		t.Error("Remove changed the user's Pi files")
	}
}

// An older extension of init-agents' own (its marker line) is replaced.
func TestInstallUpdatesItsOwnOlderExtension(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	write(t, repo, PiExtensionFile, piFile.marker+"; an older one\nexport default function () {}\n")
	changes, err := Install(repo, Options{Pi: true})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(changed(changes), "updated "+PiExtensionFile) || read(t, repo, PiExtensionFile) != PiExtension {
		t.Errorf("changes = %q; the file isn't PiExtension", changed(changes))
	}
}

// A same-named file that isn't init-agents', or a link on the way, is
// refused before anything is written; Remove leaves them alone.
func TestInstallRefusesWhatIsntItsOwn(t *testing.T) {
	t.Parallel()
	skipOnWindows(t, "symlinks need privileges on Windows")
	outside := t.TempDir()
	write(t, outside, "x.ts", "theirs\n")
	cases := map[string]func(repo string) error{
		"someone else's file": func(repo string) error {
			write(t, repo, PiExtensionFile, "// my own entire-stream extension\n")
			return nil
		},
		"the file a link": func(repo string) error {
			write(t, repo, ".pi/extensions/x", "")
			return os.Symlink(filepath.Join(outside, "x.ts"), filepath.Join(repo, PiExtensionFile))
		},
		".pi a link": func(repo string) error {
			return os.Symlink(outside, filepath.Join(repo, ".pi"))
		},
		".pi/extensions a link": func(repo string) error {
			write(t, repo, ".pi/x", "")
			return os.Symlink(outside, filepath.Join(repo, ".pi/extensions"))
		},
		".pi a file": func(repo string) error {
			write(t, repo, ".pi", "")
			return nil
		},
		"the file hard-linked": func(repo string) error {
			write(t, repo, ".pi/extensions/x", "")
			return os.Link(filepath.Join(outside, "x.ts"), filepath.Join(repo, PiExtensionFile))
		},
	}
	for name, setup := range cases {
		repo := t.TempDir()
		if err := setup(repo); err != nil {
			t.Fatal(err)
		}
		before := snapshot(t, repo)
		if _, err := Install(repo, Options{Pi: true}); err == nil {
			t.Errorf("%s: Install succeeded", name)
		}
		if got := snapshot(t, repo); got != before {
			t.Errorf("%s: Install changed the repository:\n%s\nwant\n%s", name, got, before)
		}
		if _, err := Install(repo, Options{}); err != nil {
			t.Errorf("%s: Install without Pi: %v", name, err)
		}
		if _, err := Remove(repo, Options{Pi: true}); err != nil {
			t.Errorf("%s: Remove: %v", name, err)
		}
		if got := snapshot(t, repo); got != before {
			t.Errorf("%s: Install then Remove left:\n%s\nwant\n%s", name, got, before)
		}
		if read(t, outside, "x.ts") != "theirs\n" {
			t.Fatalf("%s: wrote through the link", name)
		}
	}
}

func skipOnWindows(t *testing.T, why string) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip(why)
	}
}

// snapshot lists what is in repo, with each regular file's content and
// each link's target.
func snapshot(t *testing.T, repo string) string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(repo, func(p string, d os.DirEntry, err error) error {
		switch {
		case err != nil || p == repo:
			return err
		case d.Name() == ".entire": // the guide's folder, which Remove leaves
			return filepath.SkipDir
		}
		rel, err := filepath.Rel(repo, p)
		if err != nil {
			return err
		}
		switch {
		case d.Type()&os.ModeSymlink != 0:
			dest, err := os.Readlink(p)
			out = append(out, rel+" -> "+dest)
			return err
		case d.IsDir():
			out = append(out, rel+"/")
		default:
			data, err := os.ReadFile(p)
			out = append(out, rel+": "+string(data))
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return strings.Join(out, "\n")
}
