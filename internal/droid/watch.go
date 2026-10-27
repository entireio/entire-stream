package droid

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

// Adapted from internal/claude/watch.go (the architecture shares no helpers
// across agent packages), for the one session folder a Droid follower watches,
// through its nearest existing ancestor until Droid creates it.

type watchLocation struct {
	path     string
	fullPath string
	info     os.FileInfo
	atStore  bool
}

// directoryWatch watches one session folder: the folder itself once it
// exists, else its nearest existing ancestor, with one descriptor (which
// matters for kqueue).
type directoryWatch struct {
	watcher *fsnotify.Watcher
	store   *store
	loc     watchLocation // where it watches; zero before the first refresh
}

func newDirectoryWatch(s *store) (*directoryWatch, error) {
	native, err := fsnotify.NewBufferedWatcher(256)
	if err != nil {
		return nil, fmt.Errorf("create filesystem watcher: %w", err)
	}
	w := &directoryWatch{watcher: native, store: s}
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

// watchDirectory is where to watch s: only the configured home may resolve
// through links; every folder below it is opened without following links.
// A missing directory is watched through its nearest existing ancestor,
// without creating any Droid-owned directory.
func (s *store) watchDirectory() (watchLocation, error) {
	path := s.home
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
		if path != s.home {
			rel, err := filepath.Rel(path, s.dir)
			if err != nil {
				return watchLocation{}, fmt.Errorf("resolve missing store: %w", err)
			}
			return watchDirectoryInfo(root, resolved, filepath.Join(resolved, rel), false)
		}
		folders := []string{sessionsFolder, s.folder}
		full := filepath.Join(append([]string{resolved}, folders...)...)
		for _, part := range folders {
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

func watchDirectoryInfo(root *os.Root, path, full string, atStore bool) (watchLocation, error) {
	info, err := root.Stat(".")
	if err != nil {
		return watchLocation{}, fmt.Errorf("inspect watch directory: %w", err)
	}
	return watchLocation{path: path, fullPath: full, info: info, atStore: atStore}, nil
}

// refresh attaches the watch before the caller scans: on the folder, or
// on its nearest existing ancestor, moving it when that changed. A folder
// created while the watch moves is not seen by it, so the location is
// looked up again after attaching, until it holds (.factory, its sessions
// folder and the session folder: at most a few moves).
func (w *directoryWatch) refresh() error {
	for range 8 {
		before := w.loc.path
		if err := w.attach(); err != nil {
			return err
		}
		if w.loc.path == before {
			return nil
		}
		if loc, err := w.store.watchDirectory(); err == nil && loc.path == w.loc.path {
			return nil
		}
	}
	return errors.New("droid: the session watch folder keeps changing; restart 'entire stream'")
}

// attach moves the watch to the folder's current location, if needed.
func (w *directoryWatch) attach() error {
	loc, err := w.store.watchDirectory()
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
		if err := w.watcher.Add(loc.path); err != nil {
			return fmt.Errorf("watch the Droid session folder (check filesystem support and open-file/watch limits): %w", err)
		}
		after, err := os.Lstat(loc.path)
		if err != nil || !after.IsDir() || after.Mode()&os.ModeSymlink != 0 || !os.SameFile(loc.info, after) {
			return errors.New("droid: a session watch folder changed while attaching; restart 'entire stream'")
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
		return fmt.Errorf("remove the Droid session folder watch: %w", err)
	}
	return nil
}

// changed maps a native event onto the session folder: ok when it concerns
// it, with name the file it names, or "" to recheck the whole folder.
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
	if w.loc.atStore && filepath.Dir(path) == w.loc.path {
		return filepath.Base(path), true, nil
	}
	return "", false, nil
}

func pathAncestor(parent, path string) bool {
	rel, err := filepath.Rel(parent, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}
