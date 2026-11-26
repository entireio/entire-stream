package agentguide

import (
	_ "embed" // PiExtension, OpenCodePlugin
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/entireio/entire-stream/internal/localfs"
)

// PiExtension is the Pi extension init-agents --pi writes to PiExtensionFile:
// before Pi's edit and write tools run, it asks entire stream list --live
// --touching about the file and, when a teammate's live session edited it,
// lets the user decide (Pi reads AGENTS.md but doesn't run the checks the
// block asks for). Pi loads a project's extensions from .pi/extensions/*.ts
// in the folder it starts in (Pi's docs/extensions.md, "Extension
// Locations").
//
//go:embed pi-extension.ts
var PiExtension string

// PiExtensionFile is where init-agents --pi writes PiExtension, relative to
// the repository's root.
const PiExtensionFile = ".pi/extensions/entire-stream.ts"

// OpenCodePlugin is the OpenCode plugin init-agents --opencode writes to
// OpenCodePluginFile: before OpenCode's file-editing tools run, it runs
// entire stream check-edit --agent opencode and, when that pauses the
// edit, throws its reason (OpenCode then doesn't run the tool, and the
// model reads the reason). One file serves OpenCode 1 (its server hooks)
// and 2 (its setup).
//
//go:embed opencode-plugin.js
var OpenCodePlugin string

// OpenCodePluginFile is where init-agents --opencode writes OpenCodePlugin,
// relative to the repository's root. OpenCode loads .opencode/plugin/ and
// .opencode/plugins/ alike, so it is written in one only.
const OpenCodePluginFile = ".opencode/plugins/entire-stream.js"

// ownFile is a file init-agents writes whole: it is init-agents' own when
// it starts with marker (its first line), to replace or delete; any other
// file there is the user's.
type ownFile struct {
	path    string
	content string
	marker  string
}

var (
	piFile = ownFile{PiExtensionFile, PiExtension, "// entire-stream: written by `entire stream init-agents --pi`"}
	ocFile = ownFile{OpenCodePluginFile, OpenCodePlugin, "// entire-stream: written by `entire stream init-agents --opencode`"}
)

// ownState is what is at an ownFile's path.
type ownState int

const (
	ownNone    ownState = iota // no file (or a folder on the way is missing)
	ownOurs                    // init-agents' file, current or not
	ownCurrent                 // init-agents' file, as its content is now
)

// folders is path's folders, outermost first (.pi, .pi/extensions).
func folders(p string) []string {
	var dirs []string
	for d := path.Dir(p); d != "."; d = path.Dir(d) {
		dirs = append([]string{d}, dirs...)
	}
	return dirs
}

// inspect checks file p (relative to root) and its folders: every one that
// exists must be real (no links), the file regular with no other hard
// link. It reads the file (nil when it or a folder is missing). On
// install a problem is an error; on remove (lenient), a file behind a link
// isn't init-agents' to change: no file.
func inspect(root *os.Root, p string, lenient bool) ([]byte, error) {
	refuse := func(err error) ([]byte, error) {
		if lenient {
			return nil, nil
		}
		return nil, err
	}
	for _, d := range folders(p) {
		info, err := root.Lstat(d)
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		if err != nil {
			return nil, fmt.Errorf("inspect %s: %w", d, err)
		}
		if !info.IsDir() {
			return refuse(fmt.Errorf("%s is not a real folder (a link or a file): refusing to write into it", d))
		}
	}
	info, err := root.Lstat(p)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("inspect %s: %w", p, err)
	}
	if !info.Mode().IsRegular() {
		return refuse(fmt.Errorf("%s is not a regular file: refusing to replace it", p))
	}
	if n, ok := linkCount(root, p, info); ok && n > 1 {
		return refuse(fmt.Errorf("%s has %d hard links: refusing to replace it", p, n))
	}
	sub, err := folder(root, p)
	if err != nil {
		return nil, err
	}
	defer sub.Close()
	data, err := localfs.Read(sub, path.Base(p), maxInstructionBytes)
	if err != nil {
		return nil, err //nolint:wrapcheck // localfs names the file
	}
	if data == nil {
		data = []byte{}
	}
	return data, nil
}

// readOwn checks f's file (inspect): one there must be init-agents' own.
func readOwn(root *os.Root, f ownFile, lenient bool) (ownState, error) {
	data, err := inspect(root, f.path, lenient)
	switch {
	case err != nil || data == nil:
		return ownNone, err
	case string(data) == f.content:
		return ownCurrent, nil
	case strings.HasPrefix(string(data), f.marker):
		return ownOurs, nil
	case lenient:
		return ownNone, nil
	}
	return ownNone, fmt.Errorf("%s is not entire stream's (it doesn't start with its marker line): refusing to replace it; move it away to install entire stream's", f.path)
}

// writeFile writes data to p (relative to root), creating its folders. A
// file there keeps its mode (a settings file the user made 0600 stays
// so); a new one is 0644.
func writeFile(root *os.Root, p string, data []byte) error {
	return writeFileChecked(root, p, data, nil)
}

// writeFileChecked is writeFile, asking guard (when set) about the file,
// by its absolute path, once its folders are made and right before it is
// written (Options.Guard: the one check that the file isn't the user's
// own settings).
func writeFileChecked(root *os.Root, p string, data []byte, guard func(file string) error) error {
	for _, d := range folders(p) {
		if err := root.Mkdir(d, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("create %s: %w", d, err)
		}
	}
	if err := ask(guard, root, p); err != nil {
		return err
	}
	sub, err := folder(root, p)
	if err != nil {
		return err
	}
	defer sub.Close()
	name := path.Base(p)
	info, err := sub.Lstat(name)
	if err != nil || !info.Mode().IsRegular() {
		return localfs.WriteAtomic(sub, name, data, 0o644) //nolint:wrapcheck // localfs names the file
	}
	if err := localfs.WriteAtomic(sub, name, data, info.Mode().Perm()); err != nil {
		return err //nolint:wrapcheck // localfs names the file
	}
	// Exactly the mode it had, whatever the umask.
	if err := sub.Chmod(name, info.Mode().Perm()); err != nil {
		return fmt.Errorf("keep %s's mode: %w", p, err)
	}
	return nil
}

// ask is guard's answer about p (relative to root) by its absolute path;
// nil without a guard.
func ask(guard func(file string) error, root *os.Root, p string) error {
	if guard == nil {
		return nil
	}
	return guard(filepath.Join(root.Name(), filepath.FromSlash(p)))
}

// folder opens p's folder, one real folder at a time (no links).
func folder(root *os.Root, p string) (*os.Root, error) {
	dir := root
	for _, d := range folders(p) {
		sub, err := localfs.Child(dir, path.Base(d))
		if dir != root {
			_ = dir.Close()
		}
		if err != nil {
			return nil, err //nolint:wrapcheck // localfs names the folder
		}
		dir = sub
	}
	if dir == root {
		return root.OpenRoot(".") //nolint:wrapcheck // the root itself
	}
	return dir, nil
}

// removeFile deletes p, then its folders if that left them empty:
// init-agents can't tell whether it created them, but an empty folder there
// holds nothing for the agent.
func removeFile(root *os.Root, p string) error {
	return removeFileChecked(root, p, nil)
}

// removeFileChecked is removeFile, asking guard (when set) about the file
// right before it is deleted.
func removeFileChecked(root *os.Root, p string, guard func(file string) error) error {
	if err := ask(guard, root, p); err != nil {
		return err
	}
	if err := root.Remove(p); err != nil {
		return fmt.Errorf("delete %s: %w", p, err)
	}
	dirs := folders(p)
	for i := len(dirs) - 1; i >= 0; i-- {
		entries, err := readDir(root, dirs[i])
		if err != nil || len(entries) > 0 {
			return err
		}
		if err := root.Remove(dirs[i]); err != nil {
			return fmt.Errorf("delete the empty folder %s: %w", dirs[i], err)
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
