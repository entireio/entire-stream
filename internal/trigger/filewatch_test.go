package trigger

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

// Short timings keep the tests fast; their ratios match the defaults.
var testOptions = Options{Debounce: 60 * time.Millisecond, Quiet: 180 * time.Millisecond, QuietMax: 900 * time.Millisecond}

func newWatch(t *testing.T) *FileWatch {
	t.Helper()
	return newWatchWith(t, testOptions)
}

func newWatchWith(t *testing.T, opts Options) *FileWatch {
	t.Helper()
	w, err := NewFileWatch(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return w
}

func write(t *testing.T, path, data string) {
	t.Helper()
	if err := appendTo(path, data); err != nil {
		t.Fatal(err)
	}
}

// appendTo appends data to path, creating it; writer goroutines use it
// with t.Error, as they can't stop the test.
func appendTo(path, data string) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	_, err = f.WriteString(data)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

// writeSteadily calls write every period on its own goroutine until the test
// ends, and waits for it before the test's folders are removed: call it after
// t.TempDir, so that its cleanup runs first. It returns when each write was
// done so far.
func writeSteadily(t *testing.T, every time.Duration, write func(i int) error) func() []time.Time {
	t.Helper()
	var mu sync.Mutex
	var times []time.Time
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			case <-time.After(every):
				if err := write(i); err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				times = append(times, time.Now())
				mu.Unlock()
			}
		}
	}()
	t.Cleanup(func() {
		close(stop)
		<-done
	})
	return func() []time.Time {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(times)
	}
}

// longestPause is the longest time between from, the writes in between and
// to.
func longestPause(times []time.Time, from, to time.Time) time.Duration {
	var longest time.Duration
	last := from
	for _, at := range append(times, to) {
		if at.Before(from) || at.After(to) {
			continue
		}
		longest = max(longest, at.Sub(last))
		last = at
	}
	return longest
}

func mkdir(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(path, 0o700); err != nil {
		t.Fatal(err)
	}
}

// next returns the next Event, failing after a second.
func next(t *testing.T, w *FileWatch) Event {
	t.Helper()
	select {
	case ev := <-w.Events():
		return ev
	case err := <-w.Errors():
		t.Fatalf("watch failed: %v", err)
	case <-time.After(time.Second):
		t.Fatal("no Event within 1s")
	}
	return Event{}
}

// none fails if an Event comes within d.
func none(t *testing.T, w *FileWatch, d time.Duration) {
	t.Helper()
	select {
	case ev := <-w.Events():
		t.Fatalf("unexpected Event %+v", ev)
	case <-time.After(d):
	}
}

// waitFor reads Events until one for name in f comes.
func waitFor(t *testing.T, w *FileWatch, f *Folder, name string) {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case ev := <-w.Events():
			if ev.Folder == f && ev.Name == name {
				return
			}
		case err := <-w.Errors():
			t.Fatalf("watch failed: %v", err)
		case <-deadline:
			t.Fatalf("no Event for %q in %s", name, f.Dir())
		}
	}
}

// A burst of writes to one file makes one Event, Debounce after the first
// write: later writes don't push it back.
func TestBurstMakesOneEvent(t *testing.T) {
	t.Parallel()
	home := t.TempDir()
	mkdir(t, filepath.Join(home, "s"))
	w := newWatch(t)
	f := &Folder{Home: home, Path: []string{"s"}}
	if err := w.Watch(f, nil); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(home, "s", "a.jsonl")
	first := time.Now()
	for range 5 {
		write(t, path, "x\n")
		time.Sleep(10 * time.Millisecond)
	}
	ev := next(t, w)
	if ev.Folder != f || ev.Name != "a.jsonl" {
		t.Fatalf("Event %+v, want a.jsonl in %s", ev, f.Dir())
	}
	if took := time.Since(first); took < testOptions.Debounce {
		t.Fatalf("Event after %v, want at least the %v debounce", took, testOptions.Debounce)
	}
	none(t, w, 2*testOptions.Debounce)
}

// A file written steadily still gets an Event about every Debounce.
func TestSteadyWritesAreNotStarved(t *testing.T) {
	t.Parallel()
	home := t.TempDir()
	mkdir(t, filepath.Join(home, "s"))
	w := newWatch(t)
	f := &Folder{Home: home, Path: []string{"s"}}
	if err := w.Watch(f, nil); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(home, "s", "a.jsonl")
	writeSteadily(t, 15*time.Millisecond, func(int) error { return appendTo(path, "x\n") })
	start := time.Now()
	for range 3 {
		waitFor(t, w, f, "a.jsonl")
	}
	if took := time.Since(start); took > 10*testOptions.Debounce {
		t.Fatalf("3 Events took %v under steady writes", took)
	}
}

// Files the match leaves out make no Events.
func TestMatchFiltersFiles(t *testing.T) {
	t.Parallel()
	home := t.TempDir()
	mkdir(t, filepath.Join(home, "s"))
	w := newWatch(t)
	f := &Folder{Home: home, Path: []string{"s"}}
	if err := w.Watch(f, func(name string) bool { return name == "mine.jsonl" }); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(home, "s", "other.jsonl"), "x\n")
	none(t, w, 3*testOptions.Debounce)
	write(t, filepath.Join(home, "s", "mine.jsonl"), "x\n")
	if ev := next(t, w); ev.Folder != f || ev.Name != "mine.jsonl" {
		t.Fatalf("Event %+v, want mine.jsonl", ev)
	}
	// Watching again replaces the match.
	if err := w.Watch(f, func(name string) bool { return name == "other.jsonl" }); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(home, "s", "mine.jsonl"), "x\n")
	none(t, w, 3*testOptions.Debounce)
	write(t, filepath.Join(home, "s", "other.jsonl"), "x\n")
	if ev := next(t, w); ev.Name != "other.jsonl" {
		t.Fatalf("Event %+v, want other.jsonl", ev)
	}
}

// A folder that doesn't exist yet is watched through its nearest existing
// ancestor: creating it rechecks the folder, and its files make Events.
// Two missing folders sharing an ancestor are both followed.
func TestMissingFoldersAreWatchedThroughTheirAncestor(t *testing.T) {
	t.Parallel()
	home := t.TempDir()
	w := newWatch(t)
	a := &Folder{Home: home, Path: []string{"sessions", "a"}}
	b := &Folder{Home: home, Path: []string{"sessions", "b"}}
	for _, f := range []*Folder{a, b} {
		if err := w.Watch(f, nil); err != nil {
			t.Fatal(err)
		}
	}
	mkdir(t, filepath.Join(home, "sessions", "a"))
	waitFor(t, w, a, "")
	write(t, filepath.Join(home, "sessions", "a", "1.jsonl"), "x\n")
	waitFor(t, w, a, "1.jsonl")
	mkdir(t, filepath.Join(home, "sessions", "b"))
	waitFor(t, w, b, "")
	write(t, filepath.Join(home, "sessions", "b", "2.jsonl"), "x\n")
	waitFor(t, w, b, "2.jsonl")
	write(t, filepath.Join(home, "sessions", "a", "1.jsonl"), "y\n")
	waitFor(t, w, a, "1.jsonl")
}

// A symbolic link below Home is refused: the folder is not watched.
func TestSymlinkedFolderIsRefused(t *testing.T) {
	t.Parallel()
	home := t.TempDir()
	elsewhere := t.TempDir()
	if err := os.Symlink(elsewhere, filepath.Join(home, "s")); err != nil {
		t.Fatal(err)
	}
	w := newWatch(t)
	if err := w.Watch(&Folder{Home: home, Path: []string{"s"}}, nil); err == nil {
		t.Fatal("Watch followed a symbolic link below Home")
	}
	// The failed folder is dropped; another one is still watched.
	mkdir(t, filepath.Join(home, "ok"))
	ok := &Folder{Home: home, Path: []string{"ok"}}
	if err := w.Watch(ok, nil); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(home, "ok", "f"), "x\n")
	waitFor(t, w, ok, "f")
}

// With nothing changing, Settled closes Quiet after Settle.
func TestSettleWhenQuiet(t *testing.T) {
	t.Parallel()
	home := t.TempDir()
	mkdir(t, filepath.Join(home, "s"))
	w := newWatch(t)
	if err := w.Watch(&Folder{Home: home, Path: []string{"s"}}, nil); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	w.Settle()
	w.Settle() // a second call changes nothing
	select {
	case <-w.Settled():
	case <-time.After(time.Second):
		t.Fatal("not settled within 1s")
	}
	if took := time.Since(start); took < testOptions.Quiet || took > testOptions.QuietMax {
		t.Fatalf("settled after %v, want about %v", took, testOptions.Quiet)
	}
}

// Writes after Settle push the settle back, at most to QuietMax, and every
// Event due is received before Settled. Quiet is longer than testOptions':
// on CI's Windows runners the notifications of steady writes pause now and
// then for 180ms or more, which ended the settle early; a settle that
// ignored the writes would still end at Quiet, half of QuietMax.
func TestSettlePushedBackAtMostToQuietMax(t *testing.T) {
	t.Parallel()
	opts := Options{Debounce: testOptions.Debounce, Quiet: 450 * time.Millisecond, QuietMax: 900 * time.Millisecond}
	home := t.TempDir()
	mkdir(t, filepath.Join(home, "s"))
	w := newWatchWith(t, opts)
	f := &Folder{Home: home, Path: []string{"s"}}
	if err := w.Watch(f, func(name string) bool { return name == "a" }); err != nil {
		t.Fatal(err)
	}
	writes := writeSteadily(t, 30*time.Millisecond, func(int) error { return appendTo(filepath.Join(home, "s", "a"), "x\n") })
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	w.Settle()
	events := 0
	for {
		select {
		case ev := <-w.Events():
			if ev.Name == "a" {
				events++
			}
			continue
		case <-w.Settled():
		case <-time.After(3 * time.Second):
			t.Fatal("not settled within 3s")
		}
		break
	}
	end := time.Now()
	if took := end.Sub(start); took < opts.QuietMax-50*time.Millisecond || took > opts.QuietMax+500*time.Millisecond {
		t.Fatalf("settled after %v under steady writes, want about %v (the writer's longest pause: %v)",
			took, opts.QuietMax, longestPause(writes(), start, end))
	}
	if events == 0 {
		t.Fatal("no Events while settling")
	}
}

// Writes to files the match leaves out don't hold back the settle.
func TestSettleIgnoresUnmatchedFiles(t *testing.T) {
	t.Parallel()
	home := t.TempDir()
	mkdir(t, filepath.Join(home, "s"))
	w := newWatch(t)
	if err := w.Watch(&Folder{Home: home, Path: []string{"s"}}, func(name string) bool { return name == "mine" }); err != nil {
		t.Fatal(err)
	}
	writeSteadily(t, 30*time.Millisecond, func(int) error { return appendTo(filepath.Join(home, "s", "other"), "x\n") })
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	w.Settle()
	select {
	case <-w.Settled():
	case <-time.After(time.Second):
		t.Fatal("not settled within 1s")
	}
	if took := time.Since(start); took > testOptions.QuietMax/2 {
		t.Fatalf("settled after %v: another file's writes held it back", took)
	}
}

func TestCloseTwice(t *testing.T) {
	t.Parallel()
	w, err := NewFileWatch(Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// Once the settle is over and only ready Events are left to receive, run has
// no timer to wake for: an expired one would fire again on every pass.
func TestNoTimerWhileOnlyDeliveryIsLeft(t *testing.T) {
	t.Parallel()
	now := time.Now()
	w := &FileWatch{
		pending:  map[Event]time.Time{},
		ready:    []Event{{Name: "a"}},
		settling: true, settleAt: now.Add(-time.Millisecond), settleBy: now.Add(time.Second),
		draining: true, drainLeft: 1,
	}
	if at := w.nextDue(); !at.IsZero() {
		t.Fatalf("next wake at %v (in %v), want none", at, time.Until(at))
	}
	w.draining, w.settleAt = false, now.Add(time.Millisecond)
	if at := w.nextDue(); !at.Equal(w.settleAt) {
		t.Fatalf("next wake at %v, want the settle at %v", at, w.settleAt)
	}
}

// Files that keep changing after the settle ended don't hold Settled back,
// even when the caller reads Events slowly: it closes about QuietMax after
// Settle, once the Events due then were received.
func TestSettleBoundedUnderSteadyWritesAndASlowReader(t *testing.T) {
	t.Parallel()
	home := t.TempDir()
	mkdir(t, filepath.Join(home, "s"))
	w := newWatch(t)
	if err := w.Watch(&Folder{Home: home, Path: []string{"s"}}, nil); err != nil {
		t.Fatal(err)
	}
	writeSteadily(t, 2*time.Millisecond, func(i int) error {
		return appendTo(filepath.Join(home, "s", fmt.Sprintf("f%d", i%20)), "x\n")
	})
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	w.Settle()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case <-w.Events():
			time.Sleep(20 * time.Millisecond) // a slow reader
			continue
		case <-w.Settled():
		case <-deadline:
			t.Fatalf("not settled %v after Settle under steady writes", time.Since(start))
		}
		break
	}
	if took := time.Since(start); took > testOptions.QuietMax+2*time.Second {
		t.Fatalf("settled after %v, want about %v", took, testOptions.QuietMax)
	}
}
