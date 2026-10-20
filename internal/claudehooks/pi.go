package claudehooks

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"

	_ "embed"

	"github.com/entireio/entire-stream/internal/localfs"
)

// piExtension is the Pi extension that reports sessions to the observer.
//
//go:embed pi_extension.ts
var piExtension []byte

// PiExtensionPath is where Pi auto-discovers it (.pi/extensions/*/index.ts),
// next to (never in) the folder `entire enable --agent pi` writes.
const PiExtensionPath = ".pi/extensions/entire-stream/index.ts"

const piFolder = "entire-stream"

// piMarker starts every version of the extension (its header comment): a file
// starting with it is ours to remove, even from an older or newer binary.
const piMarker = "// entire-stream: streams this Pi session"

// errPiNotOurs: the extension's file is someone else's (no piMarker).
var errPiNotOurs = errors.New(PiExtensionPath + " is not entire-stream's extension; left in place (remove it yourself if unwanted)")

// openFolders opens (creating, if create) the folders below root, never
// through links. It never closes root; the caller closes the result.
func openFolders(root *os.Root, create bool, names ...string) (*os.Root, error) {
	cur := root
	for _, name := range names {
		var err error
		if create {
			if err = cur.Mkdir(name, 0o700); errors.Is(err, os.ErrExist) {
				err = nil
			}
		}
		var next *os.Root
		if err == nil {
			next, err = localfs.Child(cur, name)
		}
		if cur != root {
			err = errors.Join(err, cur.Close())
		}
		if err != nil {
			if next != nil {
				err = errors.Join(err, next.Close())
			}
			return nil, fmt.Errorf("open %s: %w", name, err)
		}
		cur = next
	}
	return cur, nil
}

// PiInstalled reports whether this binary's Pi extension is in place.
func (p *Project) PiInstalled(ctx context.Context) (bool, error) {
	root, err := os.OpenRoot(p.Repo)
	if err != nil {
		return false, fmt.Errorf("open checkout: %w", err)
	}
	defer root.Close()
	dir, err := openFolders(root, false, ".pi", "extensions", piFolder)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("open Pi extension folder: %w", err)
	}
	defer dir.Close()
	data, err := localfs.Read(dir, "index.ts", maxConfigBytes)
	if errors.Is(err, os.ErrNotExist) || (err == nil && !bytes.Equal(data, piExtension)) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read Pi extension: %w", err)
	}
	return p.excluded(ctx, PiExtensionPath)
}

// ChangePi writes or removes the extension, under the same consent as
// Change. It replaces or removes only a file that starts with piMarker.
// Uninstallation keeps the exclusion rule, .pi/extensions/ and the
// extension's folder if the user put anything else in it.
func (p *Project) ChangePi(ctx context.Context, install bool) (bool, error) {
	if err := p.requireUntracked(ctx, PiExtensionPath); err != nil {
		return false, err
	}
	root, err := os.OpenRoot(p.Repo)
	if err != nil {
		return false, fmt.Errorf("open checkout for the Pi extension: %w", err)
	}
	defer root.Close()
	if install {
		if err := p.ensureExcluded(ctx, PiExtensionPath, "/.pi/extensions/entire-stream/", "# Local Pi extension (entire-stream)"); err != nil {
			return false, err
		}
	}
	extensions, err := openFolders(root, install, ".pi", "extensions")
	if !install && errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("open Pi extensions folder: %w", err)
	}
	defer extensions.Close()
	dir, err := openFolders(extensions, install, piFolder)
	if !install && errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("open Pi extension folder: %w", err)
	}
	defer dir.Close()
	if !install {
		data, err := localfs.Read(dir, "index.ts", maxConfigBytes)
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("read Pi extension: %w", err)
		}
		if !bytes.HasPrefix(data, []byte(piMarker)) {
			// Like a changed Claude hook, it is no longer ours to remove; unlike
			// one, say so: the user may expect it gone.
			return false, errPiNotOurs
		}
		if err := dir.Remove("index.ts"); err != nil {
			return false, fmt.Errorf("remove Pi extension: %w", err)
		}
		// Anything else the user put in the folder stays, and so does the folder.
		if rest, err := fs.ReadDir(dir.FS(), "."); err != nil || len(rest) > 0 {
			return true, nil // keeping the folder is always safe
		}
		if err := extensions.Remove(piFolder); err != nil {
			return true, fmt.Errorf("remove Pi extension folder: %w", err)
		}
		return true, nil
	}
	before, err := localfs.Read(dir, "index.ts", maxConfigBytes)
	switch {
	case err == nil && bytes.Equal(before, piExtension):
		return false, nil
	case err == nil && !bytes.HasPrefix(before, []byte(piMarker)):
		return false, errPiNotOurs // someone else's file: never overwrite it
	case err != nil && !errors.Is(err, os.ErrNotExist):
		return false, fmt.Errorf("read Pi extension: %w", err)
	}
	if err := localfs.WriteAtomic(dir, "index.ts", piExtension, 0o600); err != nil {
		return false, fmt.Errorf("write Pi extension: %w", err)
	}
	return true, nil
}
