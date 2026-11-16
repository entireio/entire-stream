// Package localfs provides small rooted, no-symlink helpers for local hook
// configuration and transcript reads. Roots must come from the user's selected
// checkout, git's common-directory resolver, or Claude's configured home, never
// from the parent of a hook-supplied transcript path.
package localfs

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

func leaf(name string) error {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\\:") {
		return errors.New("expected a single file-name component")
	}
	return nil
}

// Child pins an existing real directory below root. The caller closes it.
func Child(root *os.Root, name string) (*os.Root, error) {
	if err := leaf(name); err != nil {
		return nil, err
	}
	before, err := root.Lstat(name)
	if err != nil {
		return nil, fmt.Errorf("inspect directory %s: %w", name, err)
	}
	if before.Mode().Type() != os.ModeDir {
		return nil, fmt.Errorf("%s: expected a real directory (no symlinks)", name)
	}
	child, err := root.OpenRoot(name)
	if err != nil {
		return nil, fmt.Errorf("open directory %s: %w", name, err)
	}
	after, err := child.Stat(".")
	if err != nil || !os.SameFile(before, after) {
		return nil, errors.Join(fmt.Errorf("%s changed while opening", name), child.Close())
	}
	return child, nil
}

// openTries bounds OpenRead's tries when another regular file replaces the
// one inspected before it is opened (an agent's atomic rewrite).
const openTries = 4

// beforeOpen, set by tests only, runs between openRead's inspection and its
// open: where an agent's rename can land.
var beforeOpen func()

// OpenRead returns a pinned regular file; callers may keep it after closing root.
func OpenRead(root *os.Root, name string) (*os.File, error) {
	if err := leaf(name); err != nil {
		return nil, err
	}
	for try := 1; ; try++ {
		f, replaced, err := openRead(root, name)
		if !replaced || try == openTries {
			return f, err
		}
	}
}

// openRead is one try of OpenRead. replaced reports a regular file replaced
// by another between the inspection and the open: worth another try.
func openRead(root *os.Root, name string) (f *os.File, replaced bool, err error) {
	before, err := root.Lstat(name)
	if err != nil {
		return nil, false, fmt.Errorf("inspect file %s: %w", name, err)
	}
	if !before.Mode().IsRegular() {
		return nil, false, fmt.Errorf("%s: expected a regular file (no symlinks)", name)
	}
	if beforeOpen != nil {
		beforeOpen()
	}
	f, err = root.OpenFile(name, os.O_RDONLY|readFlags, 0)
	if err != nil {
		return nil, false, fmt.Errorf("open file %s: %w", name, err)
	}
	after, err := f.Stat()
	if err != nil || !after.Mode().IsRegular() || !os.SameFile(before, after) {
		replaced = err == nil && after.Mode().IsRegular()
		return nil, replaced, errors.Join(fmt.Errorf("%s changed while opening", name), f.Close())
	}
	return f, false, nil
}

// OpenAppend opens a regular file for appending (0600 when created), never
// through a symbolic link; it refuses anything but a regular file. The
// caller closes it.
func OpenAppend(root *os.Root, name string) (*os.File, error) {
	if err := leaf(name); err != nil {
		return nil, err
	}
	if info, err := root.Lstat(name); err == nil && !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s: expected a regular file (no symlinks)", name)
	}
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_APPEND|os.O_CREATE|appendFlags, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open file %s for appending: %w", name, err)
	}
	if info, err := f.Stat(); err != nil || !info.Mode().IsRegular() {
		return nil, errors.Join(fmt.Errorf("%s: expected a regular file", name), f.Close())
	}
	return f, nil
}

// Truncate cuts a regular file of root to size bytes, never through a
// symbolic link; it refuses anything but a regular file. It writes through
// a handle of its own: an append-only one (OpenAppend's) can't truncate on
// Windows.
func Truncate(root *os.Root, name string, size int64) error {
	if err := leaf(name); err != nil {
		return err
	}
	info, err := root.Lstat(name)
	if err != nil {
		return fmt.Errorf("truncate %s: %w", name, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s: expected a regular file (no symlinks)", name)
	}
	f, err := root.OpenFile(name, os.O_WRONLY|appendFlags, 0)
	if err != nil {
		return fmt.Errorf("open file %s to truncate it: %w", name, err)
	}
	if info, err := f.Stat(); err != nil || !info.Mode().IsRegular() {
		return errors.Join(fmt.Errorf("%s: expected a regular file", name), f.Close())
	}
	if err := f.Truncate(size); err != nil {
		return errors.Join(fmt.Errorf("truncate %s: %w", name, err), f.Close())
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close %s: %w", name, err)
	}
	return nil
}

// Read returns a regular file's content, refusing more than limit bytes.
func Read(root *os.Root, name string, limit int64) ([]byte, error) {
	f, err := OpenRead(root, name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", name, err)
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("%s exceeds %d-byte limit", name, limit)
	}
	return data, nil
}

// WriteAtomic replaces a leaf, never writing through a link. Callers hold their
// feature's lock and refuse symlinks on the read/merge side too.
func WriteAtomic(root *os.Root, name string, data []byte, mode os.FileMode) (err error) {
	if err := leaf(name); err != nil {
		return err
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return fmt.Errorf("generate temporary file name: %w", err)
	}
	tmp := ".entire-stream-" + hex.EncodeToString(id[:]) + ".tmp"
	f, err := root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return fmt.Errorf("create temporary file: %w", err)
	}
	defer func() {
		if removeErr := root.Remove(tmp); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			err = errors.Join(err, fmt.Errorf("remove temporary file: %w", removeErr))
		}
	}()
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return fmt.Errorf("write temporary file: %w", errors.Join(err, closeErr))
	}
	if closeErr != nil {
		return fmt.Errorf("close temporary file: %w", closeErr)
	}
	if err := root.Rename(tmp, name); err != nil {
		return fmt.Errorf("replace %s: %w", name, err)
	}
	return nil
}
