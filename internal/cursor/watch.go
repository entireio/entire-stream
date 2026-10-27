package cursor

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/fsnotify/fsnotify"

	"github.com/entireio/entire-stream/internal/localfs"
)

// Adapted from internal/pi/watch.go (the architecture shares no helpers
// across agent packages), for the one folder a Cursor follower watches:
// the session's transcript folder or, while a new session is looked for,
// the transcripts folder holding it. A folder that doesn't exist yet is
// watched through its nearest existing ancestor.

type watchLocation struct {
	path     string
	fullPath string
	info     os.FileInfo
	atTarget bool
}

// directoryWatch watches one folder: the folder itself once it exists, else
// its nearest existing ancestor, with one descriptor (which matters for
// kqueue).
type directoryWatch struct {
	watcher *fsnotify.Watcher
	target  place
	loc     watchLocation // where it watches; zero before the first refresh
}

func newDirectoryWatch(target place) (*directoryWatch, error) {
	native, err := fsnotify.NewBufferedWatcher(256)
	if err != nil {
		return nil, fmt.Errorf("create filesystem watcher: %w", err)
	}
	w := &directoryWatch{watcher: native, target: target}
	if err := w.refresh(); err != nil {
		return nil, errors.Join(err, native.Close())
	}
	return w, nil
}

func (w *directoryWatch) close() error {
	if err := w.watcher.Close(); err != nil {
		return fmt.Errorf("close filesystem watcher: %w", err)
	}
	return nil
}

// retarget moves the watch to another folder. The caller looks at the new
// folder after it returns: the watch is attached first.
func (w *directoryWatch) retarget(target place) error {
	w.target = target
	return w.refresh()
}

// watchDirectory is where to watch p: only its base may resolve through
// links; every folder below it is opened without following links. A missing
// directory is watched through its nearest existing ancestor, without
// creating any Cursor-owned directory.
func (p place) watchDirectory() (watchLocation, error) {
	path := p.base
	for {
		resolved, err := filepath.EvalSymlinks(path)
		if errors.Is(err, os.ErrNotExist) {
			parent := filepath.Dir(path)
			if parent == path {
				return watchLocation{}, fmt.Errorf("resolve watch ancestor: %w", err)
			}
			path = parent
			continue
		}
		if err != nil {
			return watchLocation{}, fmt.Errorf("resolve watch path: %w", err)
		}
		root, err := os.OpenRoot(resolved)
		if err != nil {
			return watchLocation{}, fmt.Errorf("open watch directory: %w", err)
		}
		defer root.Close()
		if path != p.base {
			rel, err := filepath.Rel(path, p.dir)
			if err != nil {
				return watchLocation{}, fmt.Errorf("resolve missing folder: %w", err)
			}
			return watchDirectoryInfo(root, resolved, filepath.Join(resolved, rel), false)
		}
		full := filepath.Join(append([]string{resolved}, p.parts...)...)
		for _, part := range p.parts {
			child, err := localfs.Child(root, part)
			if errors.Is(err, os.ErrNotExist) {
				return watchDirectoryInfo(root, resolved, full, false)
			}
			if err != nil {
				return watchLocation{}, fmt.Errorf("open watch folder %s: %w", part, err)
			}
			root = child
			defer root.Close()
			resolved = filepath.Join(resolved, part)
		}
		return watchDirectoryInfo(root, resolved, full, true)
	}
}

func watchDirectoryInfo(root *os.Root, path, full string, atTarget bool) (watchLocation, error) {
	info, err := root.Stat(".")
	if err != nil {
		return watchLocation{}, fmt.Errorf("inspect watch directory: %w", err)
	}
	return watchLocation{path: path, fullPath: full, info: info, atTarget: atTarget}, nil
}

// refresh attaches the watch before the caller scans: on the folder, or on
// its nearest existing ancestor, moving it when that changed. A folder
// created while the watch moves is not seen by it, so the location is
// looked up again after attaching, until it holds. A folder removed or
// replaced while the watch attaches to it is looked up again too.
func (w *directoryWatch) refresh() error {
	for range 12 {
		before := w.loc.path
		if err := w.attach(); errors.Is(err, errMoved) {
			continue
		} else if err != nil {
			return err
		}
		if w.loc.path == before {
			return nil
		}
		if loc, err := w.target.watchDirectory(); err == nil && loc.path == w.loc.path {
			return nil
		}
	}
	return errors.New("cursor: the session watch folder keeps changing; restart 'entire stream'")
}

// errMoved: the folder attach was attaching to was removed or replaced
// meanwhile; refresh looks it up again.
var errMoved = errors.New("cursor: a session watch folder changed while attaching; restart 'entire stream'")

// attach moves the watch to the folder's current location, if needed.
func (w *directoryWatch) attach() error {
	loc, err := w.target.watchDirectory()
	if err != nil {
		return err
	}
	current := w.watcher.WatchList()
	if old := w.loc; old.path != loc.path || old.info == nil || !os.SameFile(old.info, loc.info) || !slices.Contains(current, loc.path) {
		if slices.Contains(current, loc.path) {
			if err := w.remove(loc.path); err != nil {
				return err
			}
		}
		if err := w.watcher.Add(loc.path); errors.Is(err, os.ErrNotExist) {
			return errMoved // removed since it was looked up
		} else if err != nil {
			return fmt.Errorf("watch the Cursor session folder (check filesystem support and open-file/watch limits): %w", err)
		}
		after, err := os.Lstat(loc.path)
		if err != nil || !after.IsDir() || after.Mode()&os.ModeSymlink != 0 || !os.SameFile(loc.info, after) {
			_ = w.remove(loc.path) //nolint:errcheck // looked up again
			return errMoved
		}
		if old.path != "" && old.path != loc.path {
			if err := w.remove(old.path); err != nil {
				return err
			}
		}
	}
	w.loc = loc
	return nil
}

func (w *directoryWatch) remove(path string) error {
	if err := w.watcher.Remove(path); err != nil && !errors.Is(err, fsnotify.ErrNonExistentWatch) {
		return fmt.Errorf("remove the Cursor session folder watch: %w", err)
	}
	return nil
}

// changed maps a native event onto the watched folder: ok when it concerns
// it, with name the entry it names, or "" to recheck the whole folder.
func (w *directoryWatch) changed(event fsnotify.Event) (name string, ok bool, err error) {
	if event.Op&(fsnotify.Create|fsnotify.Write|fsnotify.Remove|fsnotify.Rename|fsnotify.Chmod) == 0 {
		return "", false, nil
	}
	path := filepath.Clean(event.Name)
	if path == w.loc.path || pathAncestor(path, w.loc.fullPath) {
		if err := w.refresh(); err != nil {
			return "", false, err
		}
		// Directory-level events differ by OS. Conservatively recheck the
		// folder, including a file created before a new watch was attached.
		return "", true, nil
	}
	if w.loc.atTarget && filepath.Dir(path) == w.loc.path {
		return filepath.Base(path), true, nil
	}
	return "", false, nil
}

func pathAncestor(parent, path string) bool {
	rel, err := filepath.Rel(parent, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}
