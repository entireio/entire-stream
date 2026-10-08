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
		return nil, err
	}
	if before.Mode().Type() != os.ModeDir {
		return nil, fmt.Errorf("%s: expected a real directory (no symlinks)", name)
	}
	child, err := root.OpenRoot(name)
	if err != nil {
		return nil, err
	}
	after, err := child.Stat(".")
	if err != nil || !os.SameFile(before, after) {
		child.Close()
		return nil, fmt.Errorf("%s changed while opening", name)
	}
	return child, nil
}

// OpenRead returns a pinned regular file; callers may keep it after closing root.
func OpenRead(root *os.Root, name string) (*os.File, error) {
	if err := leaf(name); err != nil {
		return nil, err
	}
	before, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !before.Mode().IsRegular() {
		return nil, fmt.Errorf("%s: expected a regular file (no symlinks)", name)
	}
	f, err := root.OpenFile(name, os.O_RDONLY|readFlags, 0)
	if err != nil {
		return nil, err
	}
	after, err := f.Stat()
	if err != nil || !after.Mode().IsRegular() || !os.SameFile(before, after) {
		f.Close()
		return nil, fmt.Errorf("%s changed while opening", name)
	}
	return f, nil
}

func Read(root *os.Root, name string, limit int64) ([]byte, error) {
	f, err := OpenRead(root, name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("%s exceeds %d-byte limit", name, limit)
	}
	return data, nil
}

// WriteAtomic replaces a leaf, never writing through a link. Callers hold their
// feature's lock and refuse symlinks on the read/merge side too.
func WriteAtomic(root *os.Root, name string, data []byte, mode os.FileMode) error {
	if err := leaf(name); err != nil {
		return err
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return err
	}
	tmp := ".entire-stream-" + hex.EncodeToString(id[:]) + ".tmp"
	f, err := root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	defer root.Remove(tmp)
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return root.Rename(tmp, name)
}
