package streamobserver

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/entireio/entire-stream/internal/localfs"
	"github.com/fsnotify/fsnotify"
)

type watchLocation struct {
	path     string
	fullPath string
	info     os.FileInfo
	atStore  bool
}

type directoryTarget struct {
	store    *sessionStore
	location watchLocation
}

// One native watcher shares directory subscriptions across all opted-in roots
// and their child stores. Missing stores share ancestor watches rather than
// opening duplicate descriptors (especially important for kqueue).
type directoryWatch struct {
	watcher *fsnotify.Watcher
	root    *directoryTarget
	targets map[*sessionStore]*directoryTarget
	paths   map[string]os.FileInfo
}

type storeChange struct {
	store *sessionStore
	name  string // empty means reconcile the directory, not just one filename
}

func newDirectoryWatch(store *sessionStore) (*directoryWatch, error) {
	native, err := fsnotify.NewBufferedWatcher(256)
	if err != nil {
		return nil, fmt.Errorf("create filesystem watcher: %w", err)
	}
	root := &directoryTarget{store: store}
	watch := &directoryWatch{watcher: native, root: root, targets: map[*sessionStore]*directoryTarget{store: root}, paths: make(map[string]os.FileInfo)}
	if _, err := watch.refresh(); err != nil {
		return nil, errors.Join(err, native.Close())
	}
	return watch, nil
}

func (w *directoryWatch) add(store *sessionStore) error {
	if _, ok := w.targets[store]; ok {
		return nil
	}
	w.targets[store] = &directoryTarget{store: store}
	_, err := w.refresh()
	return err
}

// Only the configured home may resolve through links. All child components use
// rooted no-link reads. Missing directories are observed through their nearest
// existing ancestor, without creating any Claude-owned directories.
func (s *sessionStore) watchDirectory() (watchLocation, error) {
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

// Attach before scanning. Reconcile subscriptions as a set, so moving one child
// watch off a shared ancestor never detaches its siblings or the main store.
func (w *directoryWatch) refresh() (bool, error) {
	locations := make(map[*directoryTarget]watchLocation)
	desired := make(map[string]os.FileInfo)
	changed := false
	label := w.root.store.label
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
			return false, fmt.Errorf("watch %s session directory (check filesystem support and open-file/watch limits): %w", label, err)
		}
		after, err := os.Lstat(path)
		if err != nil || !after.IsDir() || after.Mode()&os.ModeSymlink != 0 || !os.SameFile(info, after) {
			return false, errors.New("transcript watch directory changed while attaching; restart observer")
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
	for store := range w.targets {
		changes = append(changes, storeChange{store: store})
	}
	return changes
}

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
			// Directory-level events differ by OS. Conservatively reconcile known
			// stores, including files created before a new watch was attached.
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

// events and errors are nil (a select arm that never fires) without a watch.
func (w *directoryWatch) events() <-chan fsnotify.Event {
	if w == nil {
		return nil
	}
	return w.watcher.Events
}

func (w *directoryWatch) errors() <-chan error {
	if w == nil {
		return nil
	}
	return w.watcher.Errors
}

// drop stops watching a store (a forgotten root's subagents).
func (w *directoryWatch) drop(store *sessionStore) error {
	if _, ok := w.targets[store]; !ok || store == w.root.store {
		return nil
	}
	delete(w.targets, store)
	_, err := w.refresh()
	return err
}
