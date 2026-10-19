package streamobserver

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/entireio/entire-stream/internal/localfs"
	"github.com/fsnotify/fsnotify"
)

// directoryWatch keeps one directory watch per observer, not one per session.
// When Claude hasn't created its store yet, watch the nearest existing ancestor
// and move down as directories appear. Never create agent-owned directories.
type directoryWatch struct {
	watcher *fsnotify.Watcher
	store   *sessionStore
	path    string
	info    os.FileInfo
	atStore bool
}

func newDirectoryWatch(store *sessionStore) (*directoryWatch, error) {
	watcher, err := fsnotify.NewBufferedWatcher(256)
	if err != nil {
		return nil, fmt.Errorf("create filesystem watcher: %w", err)
	}
	watch := &directoryWatch{watcher: watcher, store: store}
	if _, err := watch.refresh(); err != nil {
		return nil, errors.Join(err, watcher.Close())
	}
	return watch, nil
}

// watchDirectory returns a validated directory and its identity. Only the
// explicitly configured home (and its ancestors) may resolve through symlinks;
// projects and the selected project below that home use our no-link helpers.
func (s *sessionStore) watchDirectory() (string, os.FileInfo, bool, error) {
	path := s.home
	for {
		resolved, err := filepath.EvalSymlinks(path)
		if errors.Is(err, os.ErrNotExist) {
			parent := filepath.Dir(path)
			if parent == path {
				return "", nil, false, fmt.Errorf("resolve watch ancestor: %w", err)
			}
			path = parent
			continue
		}
		if err != nil {
			return "", nil, false, fmt.Errorf("resolve watch path: %w", err)
		}
		root, err := os.OpenRoot(resolved)
		if err != nil {
			return "", nil, false, fmt.Errorf("open watch directory: %w", err)
		}
		defer root.Close()
		if path != s.home {
			return watchDirectoryInfo(root, resolved, false)
		}
		dir := resolved
		for _, folder := range s.folders {
			child, err := localfs.Child(root, folder)
			if errors.Is(err, os.ErrNotExist) {
				return watchDirectoryInfo(root, dir, false)
			}
			if err != nil {
				return "", nil, false, fmt.Errorf("open watch folder %s: %w", folder, err)
			}
			defer child.Close()
			root, dir = child, filepath.Join(dir, folder)
		}
		return watchDirectoryInfo(root, dir, true)
	}
}

func watchDirectoryInfo(root *os.Root, path string, atStore bool) (string, os.FileInfo, bool, error) {
	info, err := root.Stat(".")
	if err != nil {
		return "", nil, false, fmt.Errorf("inspect watch directory: %w", err)
	}
	return path, info, atStore, nil
}

// refresh attaches before the initial transcript scan, closing the scan/watch
// race. It also detects directory replacement even when the pathname is equal.
func (w *directoryWatch) refresh() (bool, error) {
	path, info, atStore, err := w.store.watchDirectory()
	if err != nil {
		return false, fmt.Errorf("resolve transcript watch directory: %w", err)
	}
	if w.path == path && w.info != nil && os.SameFile(w.info, info) && slices.Contains(w.watcher.WatchList(), path) {
		return false, nil
	}
	old := w.path
	if old == path {
		if err := w.remove(old); err != nil {
			return false, err
		}
		old = ""
	}
	if err := w.watcher.Add(path); err != nil {
		return false, fmt.Errorf("watch %s session directory (check filesystem support and open-file/watch limits): %w", w.store.label, err)
	}
	// Notifications never authorize content reads; those still use sessionStore.
	// Verify the pathname wasn't redirected during the path-based fsnotify Add.
	after, err := os.Lstat(path)
	if err != nil || !after.IsDir() || after.Mode()&os.ModeSymlink != 0 || !os.SameFile(info, after) {
		return false, errors.New("transcript watch directory changed while attaching; restart observer")
	}
	if old != "" {
		if err := w.remove(old); err != nil {
			return false, err
		}
	}
	w.path, w.info, w.atStore = path, info, atStore
	return true, nil
}

func (w *directoryWatch) remove(path string) error {
	if err := w.watcher.Remove(path); err != nil && !errors.Is(err, fsnotify.ErrNonExistentWatch) {
		return fmt.Errorf("remove transcript watch: %w", err)
	}
	return nil
}

// changed returns either a single transcript basename or a request to reconcile
// all known sessions. Native directory notifications aren't equally granular on
// every OS, so parent notifications conservatively rescan; unknown files never
// discover sessions. Chmod matters for truncation/removal on kqueue/inotify.
func (w *directoryWatch) changed(event fsnotify.Event) (name string, all bool, err error) {
	if event.Op&(fsnotify.Create|fsnotify.Write|fsnotify.Remove|fsnotify.Rename|fsnotify.Chmod) == 0 {
		return "", false, nil
	}
	path := filepath.Clean(event.Name)
	if !w.atStore || path == w.path {
		if path == w.path && event.Has(fsnotify.Remove|fsnotify.Rename) {
			w.info = nil
		}
		_, err := w.refresh()
		return "", true, err
	}
	if filepath.Dir(path) == w.path {
		return filepath.Base(path), false, nil
	}
	return "", false, nil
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
