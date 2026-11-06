// Package trigger tells its caller when to look at its files again:
// debounced native file notifications on folders, and, after Settle, when
// they went quiet. It knows nothing about sessions, streams or agents.
package trigger

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/entireio/entire-stream/internal/localfs"
)

// The defaults of Options.
const (
	DefaultDebounce = 250 * time.Millisecond
	DefaultQuiet    = 750 * time.Millisecond
	DefaultQuietMax = 5 * time.Second
)

// maxPending bounds the files with an Event due; past it a change comes as
// its folder's.
const maxPending = 1 << 12

// Folder is a folder below Home, which may not exist yet. Only Home may
// resolve through symbolic links. Events carry the pointer given to Watch.
type Folder struct {
	Home string
	Path []string
}

// Dir is the folder's path.
func (f *Folder) Dir() string { return filepath.Join(append([]string{f.Home}, f.Path...)...) }

// Event says something in a watched folder may have changed. Name is the
// file, or "" to recheck the whole folder; a nil Folder means recheck every
// folder (notifications overflowed).
type Event struct {
	Folder *Folder
	Name   string
}

// Options sets the timing; zero fields take the defaults.
type Options struct {
	// Debounce: a file's Event comes this long after the first change of a
	// burst, not pushed back by later ones.
	Debounce time.Duration
	// Quiet: after Settle, how long no matching change must come.
	Quiet time.Duration
	// QuietMax: the longest wait after Settle.
	QuietMax time.Duration
}

// FileWatch watches folders with one native watcher. A missing folder is
// watched through its nearest existing ancestor; folders sharing a
// directory share its subscription. It never opens a watched file.
type FileWatch struct {
	opts   Options
	native *fsnotify.Watcher

	mu      sync.Mutex
	targets map[*Folder]*target
	paths   map[string]os.FileInfo // subscribed directories
	pending map[Event]time.Time    // Events not due yet, by when
	ready   []Event                // due, not received yet
	// After Settle, settled closes at settleAt (pushed back by changes), at
	// the latest settleBy.
	settling           bool
	settleAt, settleBy time.Time
	// draining: the settle is over; settled closes once drainLeft more
	// Events (those due when it ended) were received. Later ones don't
	// hold it back.
	draining    bool
	drainLeft   int
	settledDone bool

	events   chan Event
	errs     chan error
	settled  chan struct{}
	poke     chan struct{}
	done     chan struct{}
	finished chan struct{}
	once     sync.Once
}

type target struct {
	match func(name string) bool
	loc   watchLocation
}

type watchLocation struct {
	path     string // the directory subscribed: the folder or an ancestor
	fullPath string // the folder's path below the resolved home
	info     os.FileInfo
	atFolder bool // path is the folder itself
}

// NewFileWatch starts a FileWatch with no folders. Close stops it.
func NewFileWatch(opts Options) (*FileWatch, error) {
	if opts.Debounce <= 0 {
		opts.Debounce = DefaultDebounce
	}
	if opts.Quiet <= 0 {
		opts.Quiet = DefaultQuiet
	}
	if opts.QuietMax <= 0 {
		opts.QuietMax = DefaultQuietMax
	}
	native, err := fsnotify.NewBufferedWatcher(256)
	if err != nil {
		return nil, fmt.Errorf("trigger: create a file watcher: %w", err)
	}
	w := &FileWatch{
		opts: opts, native: native,
		targets: map[*Folder]*target{}, paths: map[string]os.FileInfo{}, pending: map[Event]time.Time{},
		events: make(chan Event), errs: make(chan error, 1), settled: make(chan struct{}),
		poke: make(chan struct{}, 1), done: make(chan struct{}), finished: make(chan struct{}),
	}
	go w.run()
	return w, nil
}

// Watch subscribes to f; call it before scanning f. match picks the files
// whose changes make Events and push back the settle (nil: every file);
// folder-level changes always make one. Watching f again replaces match.
func (w *FileWatch) Watch(f *Folder, match func(name string) bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if t, ok := w.targets[f]; ok {
		t.match = match
		return nil
	}
	w.targets[f] = &target{match: match}
	err := w.refresh()
	if err != nil {
		delete(w.targets, f)
		if again := w.refresh(); again != nil {
			return errors.Join(err, again)
		}
	}
	return err
}

// Events delivers the debounced Events.
func (w *FileWatch) Events() <-chan Event { return w.events }

// Errors delivers the failure that stopped the watch.
func (w *FileWatch) Errors() <-chan error { return w.errs }

// Settle says the files are about to stop changing. Settled closes once no
// matching change came for Quiet (at most QuietMax after Settle) and every
// Event due was received.
func (w *FileWatch) Settle() {
	w.mu.Lock()
	if !w.settling {
		now := time.Now()
		w.settling, w.settleAt, w.settleBy = true, now.Add(w.opts.Quiet), now.Add(w.opts.QuietMax)
	}
	w.mu.Unlock()
	w.wake()
}

func (w *FileWatch) Settled() <-chan struct{} { return w.settled }

// Close stops the watch; it may be called more than once.
func (w *FileWatch) Close() error {
	var err error
	w.once.Do(func() {
		close(w.done)
		<-w.finished
		if cerr := w.native.Close(); cerr != nil {
			err = fmt.Errorf("trigger: close the file watcher: %w", cerr)
		}
	})
	return err
}

func (w *FileWatch) wake() {
	select {
	case w.poke <- struct{}{}:
	default:
	}
}

// run turns native events into pending Events, hands them over when due,
// and closes settled.
func (w *FileWatch) run() {
	defer close(w.finished)
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		w.mu.Lock()
		now := time.Now()
		w.due(now)
		var out chan Event
		var next Event
		if len(w.ready) > 0 {
			out, next = w.events, w.ready[0]
		}
		var tick <-chan time.Time
		if at := w.nextDue(); !at.IsZero() {
			timer.Reset(time.Until(at))
			tick = timer.C
		} else {
			timer.Stop()
		}
		w.mu.Unlock()
		select {
		case <-w.done:
			return
		case <-w.poke:
		case <-tick:
		case out <- next:
			w.mu.Lock()
			w.ready = w.ready[1:] // only run removes from ready
			if w.drainLeft > 0 {
				w.drainLeft--
			}
			w.mu.Unlock()
		case event, ok := <-w.native.Events:
			if !ok {
				w.fail(errors.New("trigger: the file watcher stopped"))
				return
			}
			if err := w.changed(event); err != nil {
				w.fail(err)
				return
			}
		case err, ok := <-w.native.Errors:
			if !ok {
				w.fail(errors.New("trigger: the file watcher stopped"))
				return
			}
			if err := w.overflowed(err); err != nil {
				w.fail(err)
				return
			}
		}
	}
}

func (w *FileWatch) fail(err error) { w.errs <- err }

// due moves the Events due to ready. When the settle ends it moves every
// pending one too, and settled closes once those, and the ready ones before
// them, were received.
func (w *FileWatch) due(now time.Time) {
	if w.settling && !w.draining && !w.settleAt.After(now) {
		w.draining = true
		for ev := range w.pending {
			delete(w.pending, ev)
			w.ready = append(w.ready, ev)
		}
		w.drainLeft = len(w.ready)
	}
	for ev, at := range w.pending {
		if !at.After(now) {
			delete(w.pending, ev)
			w.ready = append(w.ready, ev)
		}
	}
	if w.draining && w.drainLeft == 0 && !w.settledDone {
		w.settledDone = true
		close(w.settled)
	}
}

// nextDue is when run must wake next. Once the settle is over, what is left
// is delivering the ready Events, which wakes run itself.
func (w *FileWatch) nextDue() time.Time {
	var next time.Time
	earliest := func(t time.Time) {
		if !t.IsZero() && (next.IsZero() || t.Before(next)) {
			next = t
		}
	}
	for _, at := range w.pending {
		earliest(at)
	}
	if w.settling && !w.draining {
		earliest(w.settleAt)
	}
	return next
}

// schedule makes ev due after Debounce unless it already is, and pushes back
// the settle.
func (w *FileWatch) schedule(ev Event, now time.Time) {
	if w.settling && !w.draining {
		w.settleAt = now.Add(w.opts.Quiet)
		if w.settleAt.After(w.settleBy) {
			w.settleAt = w.settleBy
		}
	}
	if ev.Name != "" && len(w.pending) >= maxPending {
		ev.Name = ""
	}
	if _, ok := w.pending[ev]; ok || slices.Contains(w.ready, ev) {
		return
	}
	w.pending[ev] = now.Add(w.opts.Debounce)
}

// changed maps a native event onto the watched folders.
func (w *FileWatch) changed(event fsnotify.Event) error {
	if event.Op&(fsnotify.Create|fsnotify.Write|fsnotify.Remove|fsnotify.Rename|fsnotify.Chmod) == 0 {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	now := time.Now()
	path := filepath.Clean(event.Name)
	for _, t := range w.targets {
		if path == t.loc.path || pathAncestor(path, t.loc.fullPath) {
			if err := w.refresh(); err != nil {
				return err
			}
			// Folder-level events differ by OS: recheck every folder.
			for f := range w.targets {
				w.schedule(Event{Folder: f}, now)
			}
			return nil
		}
	}
	for f, t := range w.targets {
		if !t.loc.atFolder || filepath.Dir(path) != t.loc.path {
			continue
		}
		name := filepath.Base(path)
		if t.match == nil || t.match(name) {
			w.schedule(Event{Folder: f, Name: name}, now)
		}
	}
	return nil
}

// overflowed handles a native error: after an overflow every folder is
// rechecked; anything else is fatal.
func (w *FileWatch) overflowed(err error) error {
	if !errors.Is(err, fsnotify.ErrEventOverflow) {
		return fmt.Errorf("trigger: the file watcher failed (no polling fallback): %w", err)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.refresh(); err != nil {
		return err
	}
	w.schedule(Event{}, time.Now())
	return nil
}

// refresh subscribes to what every folder needs now, as a set, and looks
// again until it holds (a folder created while attaching isn't seen by the
// new subscription). Called with mu.
func (w *FileWatch) refresh() error {
	for range 8 {
		locations, desired, err := w.locations()
		if err != nil {
			return err
		}
		if err := w.attach(desired); err != nil {
			return err
		}
		for t, loc := range locations {
			t.loc = loc
		}
		_, again, err := w.locations()
		if err != nil {
			return err
		}
		if samePaths(desired, again) {
			return nil
		}
	}
	return errors.New("trigger: a watched folder keeps changing; restart 'entire stream'")
}

func (w *FileWatch) locations() (map[*target]watchLocation, map[string]os.FileInfo, error) {
	locations := make(map[*target]watchLocation, len(w.targets))
	desired := make(map[string]os.FileInfo, len(w.targets))
	for f, t := range w.targets {
		loc, err := watchDirectory(f)
		if err != nil {
			return nil, nil, err
		}
		locations[t] = loc
		desired[loc.path] = loc.info
	}
	return locations, desired, nil
}

func samePaths(a, b map[string]os.FileInfo) bool {
	if len(a) != len(b) {
		return false
	}
	for path, info := range a {
		other, ok := b[path]
		if !ok || !os.SameFile(info, other) {
			return false
		}
	}
	return true
}

// attach makes the subscriptions desired, recording each change in w.paths
// as it is made, so a failure part way leaves w.paths true and a later
// refresh removes what it added.
func (w *FileWatch) attach(desired map[string]os.FileInfo) error {
	current := w.native.WatchList()
	for path, info := range desired {
		old := w.paths[path]
		if old != nil && os.SameFile(old, info) && slices.Contains(current, path) {
			continue
		}
		if slices.Contains(current, path) {
			if err := w.remove(path); err != nil {
				return err
			}
			delete(w.paths, path)
		}
		if err := w.native.Add(path); err != nil {
			return fmt.Errorf("trigger: watch %s (check filesystem support and open-file/watch limits): %w", path, err)
		}
		w.paths[path] = info
		after, err := os.Lstat(path)
		if err != nil || !after.IsDir() || after.Mode()&os.ModeSymlink != 0 || !os.SameFile(info, after) {
			return fmt.Errorf("trigger: watched folder %s changed while attaching; restart 'entire stream'", path)
		}
	}
	for path := range w.paths {
		if _, ok := desired[path]; !ok {
			if err := w.remove(path); err != nil {
				return err
			}
			delete(w.paths, path)
		}
	}
	return nil
}

func (w *FileWatch) remove(path string) error {
	if err := w.native.Remove(path); err != nil && !errors.Is(err, fsnotify.ErrNonExistentWatch) {
		return fmt.Errorf("trigger: stop watching %s: %w", path, err)
	}
	return nil
}

// watchDirectory is where to watch f: f itself, or its nearest existing
// ancestor. Below Home no link is followed.
func watchDirectory(f *Folder) (watchLocation, error) {
	path := f.Home
	for {
		resolved, err := filepath.EvalSymlinks(path)
		if errors.Is(err, os.ErrNotExist) {
			parent := filepath.Dir(path)
			if parent == path {
				return watchLocation{}, fmt.Errorf("trigger: resolve a folder to watch for %s: %w", f.Dir(), err)
			}
			path = parent
			continue
		}
		if err != nil {
			return watchLocation{}, fmt.Errorf("trigger: resolve %s: %w", path, err)
		}
		root, err := os.OpenRoot(resolved)
		if err != nil {
			return watchLocation{}, fmt.Errorf("trigger: open %s: %w", resolved, err)
		}
		defer root.Close()
		if path != f.Home {
			rel, err := filepath.Rel(path, f.Dir())
			if err != nil {
				return watchLocation{}, fmt.Errorf("trigger: resolve missing folder %s: %w", f.Dir(), err)
			}
			return locationInfo(root, resolved, filepath.Join(resolved, rel), false)
		}
		full := filepath.Join(append([]string{resolved}, f.Path...)...)
		for _, part := range f.Path {
			child, err := localfs.Child(root, part)
			if errors.Is(err, os.ErrNotExist) {
				return locationInfo(root, resolved, full, false)
			}
			if err != nil {
				return watchLocation{}, fmt.Errorf("trigger: open folder %s to watch: %w", part, err)
			}
			root = child
			defer root.Close()
			resolved = filepath.Join(resolved, part)
		}
		return locationInfo(root, resolved, full, true)
	}
}

func locationInfo(root *os.Root, path, full string, atFolder bool) (watchLocation, error) {
	info, err := root.Stat(".")
	if err != nil {
		return watchLocation{}, fmt.Errorf("trigger: inspect %s: %w", path, err)
	}
	return watchLocation{path: path, fullPath: full, info: info, atFolder: atFolder}, nil
}

func pathAncestor(parent, path string) bool {
	rel, err := filepath.Rel(parent, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}
