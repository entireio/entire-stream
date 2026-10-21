package claude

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

// Copied from internal/streamobserver/watch.go: one native watcher for the
// project stores and the opted-in roots' subagent stores.

type watchLocation struct {
	path     string
	fullPath string
	info     os.FileInfo
	atStore  bool
}

type directoryTarget struct {
	store    *store
	location watchLocation
}

// directoryWatch shares directory subscriptions across all stores. Missing
// stores share ancestor watches rather than opening duplicate descriptors
// (especially important for kqueue).
type directoryWatch struct {
	watcher *fsnotify.Watcher
	root    *directoryTarget
	targets map[*store]*directoryTarget
	paths   map[string]os.FileInfo
}

// storeChange is a notification for a store: name is the file it names, or
// empty to reconcile the whole directory.
type storeChange struct {
	store *store
	name  string
}

func newDirectoryWatch(s *store) (*directoryWatch, error) {
	native, err := fsnotify.NewBufferedWatcher(256)
	if err != nil {
		return nil, fmt.Errorf("create filesystem watcher: %w", err)
	}
	root := &directoryTarget{store: s}
	w := &directoryWatch{watcher: native, root: root, targets: map[*store]*directoryTarget{s: root}, paths: map[string]os.FileInfo{}}
	if _, err := w.refresh(); err != nil {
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

// add watches a store. On failure (e.g. a store that is a symbolic link) it
// is not watched, and the others are watched as before.
func (w *directoryWatch) add(s *store) error {
	if _, ok := w.targets[s]; ok {
		return nil
	}
	w.targets[s] = &directoryTarget{store: s}
	_, err := w.refresh()
	if err != nil {
		delete(w.targets, s)
		if _, again := w.refresh(); again != nil {
			return errors.Join(err, again)
		}
	}
	return err
}

// drop stops watching a store (an ended root's subagents).
func (w *directoryWatch) drop(s *store) error {
	if _, ok := w.targets[s]; !ok || s == w.root.store {
		return nil
	}
	delete(w.targets, s)
	_, err := w.refresh()
	return err
}

// watchDirectory is where to watch s: only the configured home may resolve
// through links; every folder below it is opened without following links.
// A missing directory is watched through its nearest existing ancestor,
// without creating any Claude-owned directory.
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
		full := filepath.Join(append([]string{resolved}, s.folders...)...)
		for _, part := range s.folders {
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

// refresh attaches the watches before the caller scans. It reconciles
// subscriptions as a set, so moving one store's watch off a shared ancestor
// never detaches the others. It reports whether any location changed.
func (w *directoryWatch) refresh() (bool, error) {
	locations := make(map[*directoryTarget]watchLocation)
	desired := make(map[string]os.FileInfo)
	changed := false
	for _, target := range w.targets {
		loc, err := target.store.watchDirectory()
		if err != nil {
			return false, err
		}
		if target.location.path != loc.path || target.location.info == nil || !os.SameFile(target.location.info, loc.info) {
			changed = true
		}
		locations[target] = loc
		desired[loc.path] = loc.info
	}
	current := w.watcher.WatchList()
	for path, info := range desired {
		old := w.paths[path]
		if old != nil && os.SameFile(old, info) && slices.Contains(current, path) {
			continue
		}
		if slices.Contains(current, path) {
			if err := w.remove(path); err != nil {
				return false, err
			}
		}
		if err := w.watcher.Add(path); err != nil {
			return false, fmt.Errorf("watch the Claude session directory (check filesystem support and open-file/watch limits): %w", err)
		}
		after, err := os.Lstat(path)
		if err != nil || !after.IsDir() || after.Mode()&os.ModeSymlink != 0 || !os.SameFile(info, after) {
			return false, errors.New("claude: a transcript watch directory changed while attaching; restart 'entire live claude'")
		}
		changed = true
	}
	for path := range w.paths {
		if _, ok := desired[path]; !ok {
			if err := w.remove(path); err != nil {
				return false, err
			}
		}
	}
	for target, loc := range locations {
		target.location = loc
	}
	w.paths = desired
	return changed, nil
}

func (w *directoryWatch) remove(path string) error {
	if err := w.watcher.Remove(path); err != nil && !errors.Is(err, fsnotify.ErrNonExistentWatch) {
		return fmt.Errorf("remove transcript watch: %w", err)
	}
	return nil
}

func (w *directoryWatch) allChanges() []storeChange {
	changes := make([]storeChange, 0, len(w.targets))
	for s := range w.targets {
		changes = append(changes, storeChange{store: s})
	}
	return changes
}

// changed maps a native event onto the stores it concerns.
func (w *directoryWatch) changed(event fsnotify.Event) ([]storeChange, error) {
	if event.Op&(fsnotify.Create|fsnotify.Write|fsnotify.Remove|fsnotify.Rename|fsnotify.Chmod) == 0 {
		return nil, nil
	}
	path := filepath.Clean(event.Name)
	var changes []storeChange
	for _, target := range w.targets {
		loc := target.location
		if path == loc.path || pathAncestor(path, loc.fullPath) {
			if _, err := w.refresh(); err != nil {
				return nil, err
			}
			// Directory-level events differ by OS. Conservatively reconcile
			// every store, including files created before a new watch was
			// attached.
			return w.allChanges(), nil
		}
		if loc.atStore && filepath.Dir(path) == loc.path {
			changes = append(changes, storeChange{store: target.store, name: filepath.Base(path)})
		}
	}
	return changes, nil
}

func pathAncestor(parent, path string) bool {
	rel, err := filepath.Rel(parent, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}
