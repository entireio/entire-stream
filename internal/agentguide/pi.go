package agentguide

import (
	_ "embed" // PiExtension
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"strings"

	"github.com/entireio/entire-stream/internal/localfs"
)

//go:embed pi-extension.ts
var piBase string

//go:embed pi-console.ts
var piConsole string

// PiExtension is the Pi extension init-agents --pi writes to PiExtensionFile:
// before Pi's edit and write tools run, it asks entire stream list --live
// --touching about the file and, when a teammate's live session edited it,
// lets the user decide (Pi reads AGENTS.md but doesn't run the checks the
// block asks for). Pi loads a project's extensions from .pi/extensions/*.ts
// in the folder it starts in (Pi's docs/extensions.md, "Extension
// Locations").
var PiExtension = piBase + "\n" + piConsole

// PiExtensionFile is where init-agents --pi writes PiExtension, relative to
// the repository's root.
const PiExtensionFile = ".pi/extensions/entire-stream.ts"

// piMarker starts PiExtension: a file there that starts with it is
// init-agents' own, to replace or delete; any other is the user's.
const piMarker = "// entire-stream: written by `entire stream init-agents --pi`"

// piDirs are PiExtensionFile's folders, outermost first.
var piDirs = []string{".pi", ".pi/extensions"}

const piName = "entire-stream.ts"

// piState is what is at PiExtensionFile.
type piState int

const (
	piNone    piState = iota // no file (or a folder on the way is missing)
	piOurs                   // init-agents' file, current or not
	piCurrent                // init-agents' file, as PiExtension is now
)

// readPi checks PiExtensionFile and its folders: every one that exists must
// be real (no links), and a file there must be init-agents' own. On
// install a problem is an error; on remove, a link or someone else's file
// is simply not init-agents' to delete (lenient set).
func readPi(root *os.Root, lenient bool) (piState, error) {
	refuse := func(err error) (piState, error) {
		if lenient {
			return piNone, nil
		}
		return piNone, err
	}
	for _, d := range piDirs {
		info, err := root.Lstat(d)
		if errors.Is(err, fs.ErrNotExist) {
			return piNone, nil
		}
		if err != nil {
			return piNone, fmt.Errorf("inspect %s: %w", d, err)
		}
		if !info.IsDir() {
			return refuse(fmt.Errorf("%s is not a real folder (a link or a file): refusing to write into it", d))
		}
	}
	info, err := root.Lstat(PiExtensionFile)
	if errors.Is(err, fs.ErrNotExist) {
		return piNone, nil
	}
	if err != nil {
		return piNone, fmt.Errorf("inspect %s: %w", PiExtensionFile, err)
	}
	if !info.Mode().IsRegular() {
		return refuse(fmt.Errorf("%s is not a regular file: refusing to replace it", PiExtensionFile))
	}
	if n, ok := linkCount(info); ok && n > 1 {
		return refuse(fmt.Errorf("%s has %d hard links: refusing to replace it", PiExtensionFile, n))
	}
	sub, err := piFolder(root)
	if err != nil {
		return piNone, err
	}
	defer sub.Close()
	data, err := localfs.Read(sub, piName, maxInstructionBytes)
	if err != nil {
		return piNone, err //nolint:wrapcheck // localfs names the file
	}
	switch {
	case string(data) == PiExtension:
		return piCurrent, nil
	case strings.HasPrefix(string(data), piMarker):
		return piOurs, nil
	}
	return refuse(fmt.Errorf("%s is not entire stream's (it doesn't start with its marker line): refusing to replace it; move it away to install entire stream's", PiExtensionFile))
}

// writePi writes PiExtension to PiExtensionFile, creating its folders.
func writePi(root *os.Root) error {
	for _, d := range piDirs {
		if err := root.Mkdir(d, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("create %s: %w", d, err)
		}
	}
	sub, err := piFolder(root)
	if err != nil {
		return err
	}
	defer sub.Close()
	return localfs.WriteAtomic(sub, piName, []byte(PiExtension), 0o644) //nolint:wrapcheck // localfs names the file
}

// piFolder opens .pi/extensions, one real folder at a time (no links).
func piFolder(root *os.Root) (*os.Root, error) {
	pi, err := localfs.Child(root, piDirs[0])
	if err != nil {
		return nil, err //nolint:wrapcheck // localfs names the folder
	}
	defer pi.Close()
	return localfs.Child(pi, path.Base(piDirs[1])) //nolint:wrapcheck // localfs names the folder
}

// removePi deletes PiExtensionFile, then its folders if that left them
// empty: init-agents can't tell whether it created them, but an empty
// .pi/extensions holds nothing for Pi.
func removePi(root *os.Root) error {
	if err := root.Remove(PiExtensionFile); err != nil {
		return fmt.Errorf("delete %s: %w", PiExtensionFile, err)
	}
	for i := len(piDirs) - 1; i >= 0; i-- {
		entries, err := readDir(root, piDirs[i])
		if err != nil || len(entries) > 0 {
			return err
		}
		if err := root.Remove(piDirs[i]); err != nil {
			return fmt.Errorf("delete the empty folder %s: %w", piDirs[i], err)
		}
	}
	return nil
}

func readDir(root *os.Root, name string) ([]fs.DirEntry, error) {
	entries, err := fs.ReadDir(root.FS(), name)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", name, err)
	}
	return entries, nil
}
