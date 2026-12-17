package opencode

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/sessionsource"
	"github.com/entireio/entire-stream/internal/trigger"
)

// These tests run Follow on a clock and a database watch of their own
// (followWith), so its timing (the 2 s poll, the 1 s gap between opencode
// runs, the 10 s while a session is active, the confirming export, the end
// and its settle) is stepped by hand, with nothing slept: each step waits
// for what Follow did (an opencode run, a timer asked for), never for time
// to pass. The exports are the fake opencode's (a shell script), as in
// follow_test.go.

// manualClock is a clock the test runs. Time moves only on Advance, which
// fires the timers due; a timer is never fired early, even for 0, so each
// look Follow schedules waits for an Advance. Ticks are sent by Tick, and
// only once Follow takes them: a Tick returns once Follow is waiting
// again, so whatever it did before is done.
type manualClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []manualTimer
	armed  chan time.Duration // each After's d, as asked
	ticks  chan time.Time     // unbuffered: a tick is taken, never queued
	ticker chan time.Duration // the Ticker's period, once asked
	done   <-chan error       // Follow's end: a Tick after it fails
}

type manualTimer struct {
	at time.Time
	c  chan time.Time
}

func newManualClock() *manualClock {
	return &manualClock{
		now:    time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		armed:  make(chan time.Duration, 64),
		ticks:  make(chan time.Time),
		ticker: make(chan time.Duration, 1),
	}
}

func (c *manualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *manualClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	c.timers = append(c.timers, manualTimer{at: c.now.Add(d), c: ch})
	c.armed <- d
	return ch
}

func (c *manualClock) Ticker(d time.Duration) (<-chan time.Time, func()) {
	c.ticker <- d
	return c.ticks, func() {}
}

// Advance moves time on by d and fires the timers due.
func (c *manualClock) Advance(d time.Duration) { c.advance(d) }

func (c *manualClock) advance(d time.Duration) (fired []chan time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	c.timers = slices.DeleteFunc(c.timers, func(tm manualTimer) bool {
		if tm.at.After(c.now) {
			return false
		}
		tm.c <- c.now
		fired = append(fired, tm.c)
		return true
	})
	return fired
}

// Fire fires the timers due now (Advance(0)), failing if there is none,
// and returns once Follow took them. A Tick sent after Fire is then taken
// only once the look the timer started is done: without the wait, Follow
// may take the tick first (both ready, its select picks either), and asks
// for no timer then, its look still pending.
func (c *manualClock) Fire(t *testing.T) {
	t.Helper()
	fired := c.advance(0)
	if len(fired) == 0 {
		t.Fatal("no timer was due")
	}
	waitFor(t, "Follow to take its timer", func() bool {
		for _, ch := range fired {
			if len(ch) > 0 {
				return false
			}
		}
		return true
	})
}

// Tick sends Follow a poll tick and returns once it took it.
func (c *manualClock) Tick(t *testing.T) {
	t.Helper()
	select {
	case c.ticks <- c.Now():
	case err := <-c.done:
		t.Fatalf("Follow returned (%v) before the tick", err)
	case <-time.After(15 * time.Second):
		t.Fatal("Follow did not take the tick")
	}
}

// Armed waits for Follow to ask for a timer and returns its duration.
func (c *manualClock) Armed(t *testing.T) time.Duration {
	t.Helper()
	select {
	case d := <-c.armed:
		return d
	case <-time.After(15 * time.Second):
		t.Fatal("Follow asked for no timer")
		return 0
	}
}

// NotArmed fails if Follow asked for a timer not yet taken by Armed.
func (c *manualClock) NotArmed(t *testing.T) {
	t.Helper()
	select {
	case d := <-c.armed:
		t.Fatalf("Follow asked for a timer of %v", d)
	default:
	}
}

// manualWatch is a database watch the test sends events through. Its
// events are unbuffered: a send returns once Follow took it.
type manualWatch struct {
	events  chan trigger.Event
	errs    chan error
	settled chan struct{}
	settle  chan struct{} // closed when Follow asks to settle
	once    sync.Once
	mu      sync.Mutex
	closed  bool
}

func newManualWatch() *manualWatch {
	return &manualWatch{events: make(chan trigger.Event), errs: make(chan error), settled: make(chan struct{}), settle: make(chan struct{})}
}

func (w *manualWatch) Events() <-chan trigger.Event { return w.events }
func (w *manualWatch) Errors() <-chan error         { return w.errs }
func (w *manualWatch) Settled() <-chan struct{}     { return w.settled }
func (w *manualWatch) Settle()                      { w.once.Do(func() { close(w.settle) }) }

func (w *manualWatch) Close() error {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()
	return nil
}

func (w *manualWatch) isClosed() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.closed
}

// notify sends a change of the database, once Follow takes it.
func (w *manualWatch) notify(t *testing.T) {
	t.Helper()
	select {
	case w.events <- trigger.Event{Folder: &trigger.Folder{}}:
	case <-time.After(15 * time.Second):
		t.Fatal("Follow did not take the notification")
	}
}

// instrument makes the fake opencode count its exports as they exit (runs), hold an
// export after it printed it while a file hold is there (saying so with
// held), and touch the database at the end of each export while a file
// touch is there, as opencode's own run does.
func (o *fakeOpenCode) instrument(t *testing.T) {
	t.Helper()
	script, err := os.ReadFile(o.cfg.Bin)
	if err != nil {
		t.Fatal(err)
	}
	wal := o.cfg.database() + "-wal"
	script = bytes.Replace(script, []byte("export_session() {\n"), []byte("export_session() {\n\ttrap 'printf x >> \"$D/runs\"' EXIT\n"), 1)
	script = bytes.Replace(script, []byte("\tcat \"$D/export-$1.json\"\n"), []byte("\tcat \"$D/export-$1.json\"\n"+
		"\tif [ -f \"$D/hold\" ]; then : > \"$D/held\"; while [ -f \"$D/hold\" ]; do sleep 0.01; done; fi\n"+
		"\tif [ -f \"$D/touch\" ]; then printf x >> '"+wal+"'; fi\n"), 1)
	if err := os.WriteFile(o.cfg.Bin, script, 0o700); err != nil {
		t.Fatal(err)
	}
	settleExecutable(t, o.cfg.Bin)
}

// runs is how many exports opencode ran.
func (o *fakeOpenCode) runs() int {
	info, err := os.Stat(filepath.Join(o.folder, "runs"))
	if err != nil {
		return 0
	}
	return int(info.Size())
}

func (o *fakeOpenCode) setBusy(busy bool) { o.busy.Store(busy) }
func (o *fakeOpenCode) isBusy() bool      { return o.busy.Load() }

// waitRuns waits for opencode's nth export and for Follow to be done with
// it: opencode records a run as it exits, before Follow took the run's end
// time, so a clock stepped sooner would move that time.
func (o *fakeOpenCode) waitRuns(t *testing.T, n int) {
	t.Helper()
	waitFor(t, "export "+strconv.Itoa(n), func() bool { return o.runs() >= n && !o.isBusy() })
	if got := o.runs(); got != n {
		t.Fatalf("opencode exported %d times, want %d", got, n)
	}
}

func (o *fakeOpenCode) remove(t *testing.T, name string) {
	t.Helper()
	if err := os.Remove(filepath.Join(o.folder, name)); err != nil {
		t.Fatal(err)
	}
}

// held says an export holds (the hold file was there when it ran).
func (o *fakeOpenCode) held() bool {
	_, err := os.Stat(filepath.Join(o.folder, "held"))
	return err == nil
}

// manualFollow is Follow of the existing session testID on a manual clock
// and watch, the fake opencode instrumented. It returns once Follow's
// first look is done (it asked for its ticker).
type manualFollow struct {
	o      *fakeOpenCode
	clk    *manualClock
	w      *manualWatch
	st     *fakeStarter
	end    chan struct{}
	done   chan error
	cancel context.CancelFunc
}

func startManual(t *testing.T, o *fakeOpenCode, before func()) *manualFollow {
	t.Helper()
	o.sessions(t, testID, o.cfg.Repo)
	s, err := Locate(t.Context(), o.cfg, testID)
	if err != nil {
		t.Fatal(err)
	}
	if before != nil {
		before()
	}
	return startManualOf(t, o, s, &fakeStarter{})
}

// startManualOf is startManual of session s, started with st.
func startManualOf(t *testing.T, o *fakeOpenCode, s Session, st Starter) *manualFollow {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	m := &manualFollow{o: o, clk: newManualClock(), w: newManualWatch(), end: make(chan struct{}), done: make(chan error, 1), cancel: cancel}
	switch st := st.(type) {
	case *fakeStarter:
		m.st = st
	case *failingStarter:
		m.st = &st.fakeStarter
	}
	m.clk.done = m.done
	go func() {
		m.done <- followWith(ctx, o.cfg, s, st, m.end, m.clk, func(string) (watcher, error) { return m.w, nil }, o.setBusy)
	}()
	t.Cleanup(cancel)
	return m
}

// failingStarter fails its first fails starts.
type failingStarter struct {
	fakeStarter

	fails int
}

func (f *failingStarter) Start(ctx context.Context, tr sessionsource.Transcript) (sessionsource.Session, error) {
	f.mu.Lock()
	if f.fails > 0 {
		f.fails--
		f.mu.Unlock()
		return nil, errors.New("the stream's lock is held")
	}
	f.mu.Unlock()
	return f.fakeStarter.Start(ctx, tr)
}

// firstLook waits for Follow's first look to end (Follow asks for its
// ticker after it) and checks the ticker is the 2 s poll.
func (m *manualFollow) firstLook(t *testing.T) {
	t.Helper()
	select {
	case d := <-m.clk.ticker:
		if d != poll {
			t.Fatalf("the database is compared every %v, want %v", d, poll)
		}
	case err := <-m.done:
		t.Fatalf("Follow returned %v before its first look ended", err)
	case <-time.After(15 * time.Second):
		t.Fatal("Follow's first look did not end")
	}
}

func (m *manualFollow) session() *fakeSession {
	m.st.mu.Lock()
	defer m.st.mu.Unlock()
	return m.st.sessions[0]
}

func (s *fakeSession) changes() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.changed
}

// folds waits for the log to fold to export file (Follow writes it once
// opencode exited).
func (m *manualFollow) folds(t *testing.T, file string) {
	t.Helper()
	want := wantFold(t, fixture(t, file))
	deadline := time.Now().Add(10 * time.Second)
	for {
		got := fold(t, readLog(t, m.o.cfg.Repo, testID))
		if bytes.Equal(got, want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the log folds to\n%s\nwant (%s)\n%s", got, file, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// woken waits for the stream to have been woken n times (Changed, once
// the log was written), and fails if more.
func (m *manualFollow) woken(t *testing.T, n int) {
	t.Helper()
	waitFor(t, "the stream woken "+strconv.Itoa(n)+" times", func() bool { return m.session().changes() >= n })
	if got := m.session().changes(); got != n {
		t.Fatalf("the stream was woken %d times, want %d", got, n)
	}
}

// After an export that changed something, the session is exported once
// more a gap (1 s) later, then on every poll (2 s) until 10 s after that
// export, changed database or not; after that a poll exports only when the
// database's files changed, and finds such a change with no notification.
func TestFollowTimingPollAndActive(t *testing.T) {
	t.Parallel()
	// Claimed (attach), the first export runs before the stream starts and
	// is the first look's own: the same exports, wakes and timers.
	for _, claimed := range []bool{false, true} {
		t.Run(fmt.Sprintf("claimed=%v", claimed), func(t *testing.T) {
			t.Parallel()
			o := newFakeOpenCode(t, "2.2.6")
			o.cfg.Claimed = claimed
			o.instrument(t)
			o.exports(t, "v1_1.json")
			m := startManual(t, o, nil)
			m.firstLook(t)
			start := m.clk.Now()
			to := func(at time.Duration) { m.clk.Advance(start.Add(at).Sub(m.clk.Now())) }
			o.waitRuns(t, 1)
			m.folds(t, "v1_1.json")

			// The export changed something: once more, a gap later.
			if d := m.clk.Armed(t); d != minGap {
				t.Fatalf("the export after a change waits %v, want %v", d, minGap)
			}
			m.clk.Advance(minGap)
			o.waitRuns(t, 2)
			// Every poll while active (until 10 s after the first export): at 2,
			// 4, 6 and 8 s, the database unchanged.
			for i := 3; i <= 6; i++ {
				to(time.Duration(i-2) * poll)
				m.clk.Tick(t)
				if d := m.clk.Armed(t); d != 0 {
					t.Fatalf("a poll while active waits %v", d)
				}
				m.clk.Advance(0)
				o.waitRuns(t, i)
			}
			// At 10 s the session is no longer active: a poll exports nothing while
			// the database is as the last run left it.
			for at := active; at <= active+2*poll; at += poll {
				to(at)
				m.clk.Tick(t) // also: the look before is done (Fire)
				m.clk.Armed(t)
				m.clk.Fire(t)
			}
			to(active + 3*poll)
			m.clk.Tick(t)
			m.clk.Armed(t)
			if got := o.runs(); got != 6 {
				t.Fatalf("opencode exported %d times, want 6: polls after the active 10 s exported", got)
			}
			// A change no notification told of: the next poll exports it.
			o.exports(t, "v1_2.json")
			o.touch(t)
			m.clk.Advance(0)
			o.waitRuns(t, 7)
			m.folds(t, "v1_2.json")
			m.woken(t, 2)
			m.cancel()
			finished(t, m.done)
		})
	}
}

// A notification right after an opencode run waits for the rest of the
// gap (1 s); a second notification within it adds no export: two changes
// in one gap are one export.
func TestFollowTimingTwoChangesInOneGap(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	o.instrument(t)
	o.exports(t, "v1_1.json")
	m := startManual(t, o, func() { update(t, o.cfg.Repo, testID, fixture(t, "v1_1.json")) })
	m.firstLook(t)
	o.waitRuns(t, 1) // streamed before: nothing changed, nothing more asked
	m.clk.NotArmed(t)

	m.clk.Advance(400 * time.Millisecond)
	o.exports(t, "v1_2.json")
	o.touch(t)
	m.w.notify(t)
	if d := m.clk.Armed(t); d != minGap-400*time.Millisecond {
		t.Fatalf("a notification 400 ms after a run waits %v, want the rest of the gap", d)
	}
	o.exports(t, "v1_3.json")
	o.touch(t)
	m.w.notify(t)
	m.clk.Tick(t) // the second notification was taken: no timer of its own
	m.clk.NotArmed(t)
	m.clk.Advance(minGap)
	o.waitRuns(t, 2)
	m.folds(t, "v1_3.json")
	m.woken(t, 1)
	m.cancel()
	finished(t, m.done)
}

// An export that changed nothing while the database changed under it (its
// own touch, or a write it may have missed) is confirmed by exactly one
// more export, a gap later; that export's own touch asks for no other.
func TestFollowTimingConfirmsOnce(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "2.2.6")
	o.instrument(t)
	o.write(t, "touch", "") // each export touches the database, as opencode's does
	o.exports(t, "v1_1.json")
	m := startManual(t, o, func() { update(t, o.cfg.Repo, testID, fixture(t, "v1_1.json")) })
	m.firstLook(t)
	o.waitRuns(t, 1)
	if d := m.clk.Armed(t); d != minGap {
		t.Fatalf("the confirming export waits %v, want %v", d, minGap)
	}
	m.clk.Advance(minGap)
	o.waitRuns(t, 2)
	// Quiet: polls past the active time find the database as the last run
	// left it, its own touch included.
	for range 3 {
		m.clk.Advance(active)
		m.clk.Tick(t)
		m.clk.Armed(t)
		m.clk.Fire(t)
	}
	m.clk.Tick(t)
	if got := o.runs(); got != 2 {
		t.Fatalf("opencode exported %d times, want 2 (the export and its confirmation)", got)
	}
	if got := m.session().changes(); got != 0 {
		t.Errorf("the stream was woken %d times for no change", got)
	}
	m.cancel()
	finished(t, m.done)
}

// A change made while an export runs, which that export missed, is not
// lost: once the export ends, it is exported. The database changed under
// the export, so the confirming export finds it; the notification that
// comes with it arms the same export, a second route to it, which this
// test does not tell apart (a notification with no database change exports
// nothing, by design).
func TestFollowTimingChangeDuringAnExport(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	o.instrument(t)
	o.write(t, "hold", "")
	o.exports(t, "v1_1.json")
	m := startManual(t, o, func() { update(t, o.cfg.Repo, testID, fixture(t, "v1_1.json")) })
	waitFor(t, "the export to hold", func() bool { return o.held() })
	// The session changes after the export printed it.
	o.exports(t, "v1_2.json")
	o.touch(t)
	notified := make(chan struct{})
	go func() {
		defer close(notified)
		m.w.events <- trigger.Event{Folder: &trigger.Folder{}}
	}()
	o.remove(t, "hold")
	m.firstLook(t)
	<-notified
	m.clk.Advance(minGap)
	o.waitRuns(t, 2)
	m.folds(t, "v1_2.json")
	m.woken(t, 1)
	m.cancel()
	finished(t, m.done)
}

// An export that fails marks the session's log (.export-failed, which
// list shows), says why once, and wakes no stream; the next change is
// exported again, and once that works the mark is gone.
func TestFollowTimingFailedThenWorkingExport(t *testing.T) {
	t.Parallel()
	// Claimed (attach), the first export runs before the stream starts and
	// is the first look's own: the same exports, wakes and timers.
	for _, claimed := range []bool{false, true} {
		t.Run(fmt.Sprintf("claimed=%v", claimed), func(t *testing.T) {
			t.Parallel()
			o := newFakeOpenCode(t, "2.2.6")
			o.cfg.Claimed = claimed
			o.instrument(t)
			o.exports(t, "v1_2.json")
			o.write(t, "fail", "")
			m := startManual(t, o, nil)
			m.firstLook(t)
			o.waitRuns(t, 1)
			marked := func() bool {
				_, err := os.Lstat(filepath.Join(o.cfg.Repo, ".entire", "tmp", "opencode", failedName(testID)))
				return err == nil
			}
			if !marked() {
				t.Fatal("a failed export left no mark")
			}
			if n := testLogSize(o.cfg); n != 0 {
				t.Fatalf("a failed export wrote %d bytes", n)
			}
			if got := m.session().changes(); got != 0 {
				t.Fatalf("a failed export woke the stream %d times", got)
			}
			m.clk.NotArmed(t) // nothing changed: no retry until the next change

			o.touch(t)
			m.w.notify(t)
			m.clk.Advance(m.clk.Armed(t))
			o.waitRuns(t, 2)
			if marked() {
				t.Error("the mark stayed after an export worked")
			}
			m.folds(t, "v1_2.json")
			m.woken(t, 1)
			if r := o.reports.String(); strings.Count(r, "Cannot export OpenCode session "+testID) != 1 {
				t.Errorf("the failure is not reported once:\n%s", r)
			}
			m.cancel()
			finished(t, m.done)
		})
	}
}

// opencode exits (end is closed) while an export runs: that export ends,
// nothing more is exported until the database settled, then one last
// export takes what opencode wrote as it exited, and only then is the
// session ended and flushed, and its stream stopped.
func TestFollowTimingEndDuringAnExport(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	o.instrument(t)
	o.write(t, "hold", "")
	o.exports(t, "v1_1.json")
	m := startManual(t, o, nil)
	waitFor(t, "the export to hold", func() bool { return o.held() })
	close(m.end)
	o.exports(t, "v1_3.json") // the last changes, written as opencode exits
	o.touch(t)
	o.remove(t, "hold")
	m.firstLook(t)
	select {
	case <-m.w.settle:
	case <-time.After(15 * time.Second):
		t.Fatal("Follow did not wait for the database to settle")
	}
	m.clk.Advance(time.Minute) // the export once more, asked before the end: dropped
	m.clk.Tick(t)
	m.w.notify(t)
	if got := o.runs(); got != 1 {
		t.Fatalf("opencode exported %d times before the database settled, want 1", got)
	}
	if got := m.session().log(); got != "" {
		t.Fatalf("session calls %q before the last export", got)
	}
	close(m.w.settled)
	finished(t, m.done)
	if got := o.runs(); got != 2 {
		t.Fatalf("opencode exported %d times, want 2 (the last export once settled)", got)
	}
	m.folds(t, "v1_3.json")
	if got := m.session().log(); got != endedFlushedStopped {
		t.Errorf("session calls %q, want ended, flushed, stopped", got)
	}
	if got := m.session().changes(); got != 2 {
		t.Errorf("the stream was woken %d times, want 2", got)
	}
	if !m.w.isClosed() {
		t.Error("the watch was not closed")
	}
}

// Ctrl-C (ctx ends) while an export runs: opencode is stopped, Follow
// returns at once, the stream is stopped but not ended (it resumes on the
// next run), and the stopped export is no failure: no mark, no report.
func TestFollowTimingCancelDuringAnExport(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "2.2.6")
	o.instrument(t)
	o.write(t, "hold", "")
	o.exports(t, "v1_1.json")
	m := startManual(t, o, nil)
	waitFor(t, "the export to hold", func() bool { return o.held() })
	m.cancel()
	select {
	case err := <-m.done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(commandTimeout / 2):
		t.Fatal("Follow did not return when its context ended during an export")
	}
	if got := m.session().log(); got != "stop" {
		t.Errorf("session calls %q, want only stop", got)
	}
	if _, err := os.Lstat(filepath.Join(o.cfg.Repo, ".entire", "tmp", "opencode", failedName(testID))); err == nil {
		t.Error("the stopped export was marked failed")
	}
	if r := o.reports.String(); strings.Contains(r, "Cannot export") {
		t.Errorf("the stopped export was reported as failed:\n%s", r)
	}
	if !m.w.isClosed() {
		t.Error("the watch was not closed")
	}
}

// A run that restarts on a log an earlier run left cut short (a partial
// last line, the process killed mid-write) writes the next lines after it
// on lines of their own, writes no unchanged message again, and the log
// folds to the session's last export.
func TestFollowTimingResumesAPartialLog(t *testing.T) {
	t.Parallel()
	// Claimed (attach), the first export runs before the stream starts and
	// is the first look's own: the same exports, wakes and timers.
	for _, claimed := range []bool{false, true} {
		t.Run(fmt.Sprintf("claimed=%v", claimed), func(t *testing.T) {
			t.Parallel()
			o := newFakeOpenCode(t, "1.18.33")
			o.cfg.Claimed = claimed
			o.instrument(t)
			o.exports(t, "v1_2.json")
			m := startManual(t, o, func() {
				update(t, o.cfg.Repo, testID, fixture(t, "v1_1.json"))
				f, err := os.OpenFile(logPath(o.cfg, testID), os.O_APPEND|os.O_WRONLY, 0)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := f.WriteString(`{"info":{"id":"msg_`); err != nil {
					t.Fatal(err)
				}
				_ = f.Close()
			})
			before := readLog(t, o.cfg.Repo, testID)
			m.firstLook(t)
			o.waitRuns(t, 1)
			close(m.end)
			<-m.w.settle
			close(m.w.settled)
			finished(t, m.done)
			log := readLog(t, o.cfg.Repo, testID)
			if !bytes.HasPrefix(log, before) || log[len(before)] != '\n' {
				t.Fatalf("the partial line was not ended before the next write:\n%s", log)
			}
			seen := map[string]int{}
			for _, line := range bytes.Split(bytes.TrimSuffix(log, []byte("\n")), []byte("\n")) {
				if id, ok := messageID(line); ok {
					seen[id+string(line)]++
				}
			}
			for k, n := range seen {
				if n > 1 {
					t.Errorf("a line was written %d times: %s", n, k)
				}
			}
			m.folds(t, "v1_2.json")
		})
	}
}

// Follow leaves nothing running once it returns, whether opencode exited
// (end) or the run was stopped (ctx), with the real database watch.
func TestFollowLeavesNoGoroutines(t *testing.T) { //nolint:paralleltest // counts the process's goroutines
	for _, stop := range []string{"end", "ctx"} {
		t.Run(stop, func(t *testing.T) {
			o := newFakeOpenCode(t, "2.2.6")
			o.sessions(t, testID, o.cfg.Repo)
			o.exports(t, "v1_1.json")
			s, err := Locate(t.Context(), o.cfg, testID)
			if err != nil {
				t.Fatal(err)
			}
			baseline := runtime.NumGoroutine()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			end, done := make(chan struct{}), make(chan error, 1)
			go func() { done <- Follow(ctx, o.cfg, s, &fakeStarter{}, end) }()
			waitFor(t, "the first export", func() bool { return testLogSize(o.cfg) > 0 })
			if stop == "end" {
				close(end)
			} else {
				cancel()
			}
			finished(t, done)
			deadline := time.Now().Add(10 * time.Second)
			for runtime.NumGoroutine() > baseline {
				if time.Now().After(deadline) {
					buf := make([]byte, 1<<20)
					t.Fatalf("%d goroutines, %d before Follow:\n%s", runtime.NumGoroutine(), baseline, buf[:runtime.Stack(buf, true)])
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
}

// A stream that can't start (its lock held by another run) is reported and
// started again on the next change, and the session's messages, exported
// only once it started, are all streamed.
func TestFollowTimingStartFailsThenWorks(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "2.2.6")
	o.instrument(t)
	o.exports(t, "v1_1.json")
	o.sessions(t, testID, o.cfg.Repo)
	s, err := Locate(t.Context(), o.cfg, testID)
	if err != nil {
		t.Fatal(err)
	}
	st := &failingStarter{fails: 1}
	m := startManualOf(t, o, s, st)
	m.firstLook(t)
	if r := o.reports.String(); !strings.Contains(r, NotStreaming+" "+testID+": cannot start its stream (tried again on the next change): the stream's lock is held") {
		t.Fatalf("reports:\n%s", r)
	}
	if got := o.runs(); got != 0 {
		t.Fatalf("opencode exported %d times without a stream", got)
	}
	o.touch(t)
	m.w.notify(t)
	m.clk.Advance(m.clk.Armed(t))
	o.waitRuns(t, 1)
	m.folds(t, "v1_1.json")
	if got := st.started(); !slices.Equal(got, []string{testID}) {
		t.Fatalf("started %v", got)
	}
	close(m.end)
	<-m.w.settle
	close(m.w.settled)
	finished(t, m.done)
	if got := m.session().log(); got != endedFlushedStopped {
		t.Errorf("session calls %q", got)
	}
}

// Claimed (attach), a stream that can't start still has its export written
// to the log (under the caller's claim, so by no other run); the start that
// works counts what was written then as its first export's changes: the
// stream is woken, and Ctrl-C during the export is no refusal.
func TestFollowTimingClaimedStartFailsThenWorks(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "2.2.6")
	o.cfg.Claimed = true
	o.instrument(t)
	o.exports(t, "v1_1.json")
	o.sessions(t, testID, o.cfg.Repo)
	s, err := Locate(t.Context(), o.cfg, testID)
	if err != nil {
		t.Fatal(err)
	}
	st := &failingStarter{fails: 1}
	m := startManualOf(t, o, s, st)
	m.firstLook(t)
	if r := o.reports.String(); !strings.Contains(r, "cannot start its stream") {
		t.Fatalf("reports:\n%s", r)
	}
	if testLogSize(o.cfg) == 0 {
		t.Fatal("the claimed session's export was not written while its stream could not start")
	}
	o.touch(t)
	m.w.notify(t)
	m.clk.Advance(m.clk.Armed(t))
	waitFor(t, "the stream started", func() bool { return len(st.started()) == 1 })
	m.woken(t, 1)
	m.folds(t, "v1_1.json")
	close(m.end)
	<-m.w.settle
	close(m.w.settled)
	finished(t, m.done)
}

// ctxStarter starts streams as fakeStarter does, but fails once its
// context ended, as livestream's does.
type ctxStarter struct{ fakeStarter }

func (s *ctxStarter) Start(ctx context.Context, tr sessionsource.Transcript) (sessionsource.Session, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.fakeStarter.Start(ctx, tr)
}

// Stopped (Ctrl-C) during a claimed session's first export, which runs
// before its stream starts, Follow ends without reporting the start the
// stop made fail as a refusal: nothing was refused.
func TestFollowTimingClaimedStopDuringTheFirstExport(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "2.2.6")
	o.cfg.Claimed = true
	o.instrument(t)
	o.exports(t, "v1_1.json")
	o.sessions(t, testID, o.cfg.Repo)
	o.write(t, "hold", "")
	s, err := Locate(t.Context(), o.cfg, testID)
	if err != nil {
		t.Fatal(err)
	}
	st := &ctxStarter{}
	m := startManualOf(t, o, s, st)
	waitFor(t, "the first export running", func() bool {
		_, err := os.Stat(filepath.Join(o.folder, "held"))
		return err == nil
	})
	m.cancel()
	if err := os.Remove(filepath.Join(o.folder, "hold")); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-m.done:
		_ = err // stopped: its error is the cancel
	case <-time.After(10 * time.Second):
		t.Fatal("Follow did not end once stopped")
	}
	if r := o.reports.String(); strings.Contains(r, "cannot start its stream") {
		t.Fatalf("a stop reported as a refusal:\n%s", r)
	}
}

// What the end says when nothing was streamed: no new session appeared, or
// the one session found could never start its stream.
func TestFollowTimingEndsWithNothingStreamed(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ name, want string }{
		{"no new session", "No new OpenCode session appeared in "},
		{"never started", "The OpenCode session was refused (see above); nothing was streamed."},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			o := newFakeOpenCode(t, "1.18.33")
			o.instrument(t)
			o.exports(t, "v1_1.json")
			var s Session
			var err error
			st := &failingStarter{}
			if tt.name == "no new session" {
				s, err = Expect(t.Context(), o.cfg, o.cfg.Repo)
			} else {
				o.sessions(t, testID, o.cfg.Repo)
				s, err = Locate(t.Context(), o.cfg, testID)
				st.fails = 100
			}
			if err != nil {
				t.Fatal(err)
			}
			m := startManualOf(t, o, s, st)
			m.firstLook(t)
			close(m.end)
			<-m.w.settle
			close(m.w.settled)
			finished(t, m.done)
			if r := o.reports.String(); !strings.Contains(r, tt.want) {
				t.Errorf("reports:\n%s\nwant %q", r, tt.want)
			}
			if got := st.started(); got != nil {
				t.Errorf("started %v", got)
			}
			if got := o.runs(); got != 0 {
				t.Errorf("opencode exported %d times", got)
			}
		})
	}
}

// File notifications that overflowed are said and checked like a change;
// a watch that fails ends Follow with its error, the stream stopped, not
// ended.
func TestFollowTimingWatchOverflowAndFailure(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "2.2.6")
	o.instrument(t)
	o.exports(t, "v1_1.json")
	m := startManual(t, o, func() { update(t, o.cfg.Repo, testID, fixture(t, "v1_1.json")) })
	m.firstLook(t)
	o.waitRuns(t, 1)
	o.exports(t, "v1_2.json")
	o.touch(t)
	select {
	case m.w.events <- trigger.Event{}: // Folder nil: overflowed
	case <-time.After(15 * time.Second):
		t.Fatal("Follow did not take the overflow")
	}
	m.clk.Advance(m.clk.Armed(t))
	o.waitRuns(t, 2)
	m.folds(t, "v1_2.json")
	if r := o.reports.String(); !strings.Contains(r, "File notifications overflowed") {
		t.Errorf("the overflow is not said:\n%s", r)
	}
	m.w.errs <- errors.New("watch broke")
	select {
	case err := <-m.done:
		if err == nil || !strings.Contains(err.Error(), "watch broke") {
			t.Fatalf("Follow returned %v, want the watch's error", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Follow did not return on the watch's error")
	}
	if got := m.session().log(); got != "stop" {
		t.Errorf("session calls %q, want only stop", got)
	}
}

// A change of the session that shows in no change of the database files
// (OpenCode wrote it while opencode ran, so it was taken for the run's own
// touch) is still exported while the session is active: the next poll
// exports whatever the database shows.
func TestFollowTimingActiveExportsAnUnseenChange(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	o.instrument(t)
	o.exports(t, "v1_1.json")
	m := startManual(t, o, nil)
	m.firstLook(t)
	m.clk.Advance(m.clk.Armed(t)) // the export once more
	o.waitRuns(t, 2)
	m.clk.Advance(poll)
	m.clk.Tick(t)
	m.clk.Armed(t)
	o.exports(t, "v1_2.json") // no touch: the database looks as the last run left it
	m.clk.Advance(0)
	o.waitRuns(t, 3)
	m.folds(t, "v1_2.json")
	m.woken(t, 2)
	m.cancel()
	finished(t, m.done)
}

// drain runs the exports Follow asks for (each timer it arms, the clock
// moved by its gap) until it asks for none for a second while idle.
func (m *manualFollow) drain(t *testing.T) {
	t.Helper()
	for {
		select {
		case d := <-m.clk.armed:
			m.clk.Advance(d)
		case <-time.After(time.Second):
			if !m.o.isBusy() {
				return
			}
		case err := <-m.done:
			t.Fatalf("Follow returned %v", err)
		}
	}
}

// change changes the database, says so, and runs the exports it brings.
func (m *manualFollow) change(t *testing.T) {
	t.Helper()
	m.o.touch(t)
	m.w.notify(t)
	m.drain(t)
}

// endFollow ends Follow as the agent's exit does, once the database
// settled.
func (m *manualFollow) endFollow(t *testing.T) {
	t.Helper()
	close(m.end)
	select {
	case <-m.w.settle:
	case <-time.After(15 * time.Second):
		t.Fatal("Follow did not wait for the database to settle")
	}
	close(m.w.settled)
	finished(t, m.done)
}

// A finished subagent gets one more export after its window, on a poll
// with the database quiet; then changes export the root only; a new call
// naming it (a reused subagent, its call completed when first seen)
// exports it again.
func TestFollowTimingFinishedSubagent(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	o.instrument(t)
	o.exportsAs(t, testID, exportOf(testID, "", true, taskPart("prt_t1", testChild, "completed")))
	o.exportsAs(t, testChild, exportOf(testChild, testID, true, textPart("done")))
	m := startManual(t, o, nil)
	m.firstLook(t)
	m.drain(t)
	n := o.exportsOf(testChild)
	if n == 0 {
		t.Fatal("the subagent was not exported")
	}
	m.clk.Advance(active)
	m.clk.Tick(t)
	m.drain(t)
	if got := o.exportsOf(testChild); got != n+1 {
		t.Fatalf("after its window the subagent was exported %d more times, want its final export", got-n)
	}
	for range 3 {
		before := o.exportsOf(testID)
		m.change(t)
		if o.exportsOf(testID) == before {
			t.Fatal("a change did not export the root")
		}
	}
	if got := o.exportsOf(testChild); got != n+1 {
		t.Fatalf("a finished subagent was exported %d more times on changes", got-n-1)
	}
	o.exportsAs(t, testID, exportOf(testID, "", true, taskPart("prt_t1", testChild, "completed"), taskPart("prt_t2", testChild, "completed")))
	m.change(t)
	if got := o.exportsOf(testChild); got <= n+1 {
		t.Fatal("a reused subagent was not exported")
	}
	m.endFollow(t)
}

// A background subagent (its call completed at launch, the subagent shows
// only its prompt) stays exported on changes after its window, because
// its work isn't done: its late reply is streamed. At the end, an active
// subagent is exported once more.
func TestFollowTimingBackgroundSubagent(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	o.instrument(t)
	o.exportsAs(t, testID, exportOf(testID, "", true, taskPart("prt_t1", testChild, "completed")))
	o.exportsAs(t, testChild, exportOf(testChild, testID, false))
	m := startManual(t, o, nil)
	m.firstLook(t)
	m.drain(t)
	m.clk.Advance(active)
	m.clk.Tick(t)
	m.drain(t)
	n := o.exportsOf(testChild)
	m.change(t) // its prompt still: exported, being active
	if got := o.exportsOf(testChild); got != n+1 {
		t.Fatalf("an unfinished subagent was exported %d times on a change, want 1", got-n)
	}
	o.exportsAs(t, testChild, exportOf(testChild, testID, true, textPart("late reply")))
	m.change(t)
	log := filepath.Join(childDir(o.cfg.Repo), testChild+".redacted.jsonl")
	if b, err := os.ReadFile(log); err != nil || !strings.Contains(string(b), "late reply") {
		t.Fatalf("the late reply is not in the subagent's log (%v)", err)
	}
	before := o.exportsOf(testChild)
	m.endFollow(t)
	if o.exportsOf(testChild) == before {
		t.Error("the end did not export an active subagent")
	}
}

// A subagent stuck running (its call and its own tool never finish, and
// nothing changes in it) is exported on every change for 5 minutes; then
// it gets its final export, and after that at most one export a minute
// while the database changes. The end exports it once more, within the
// minute, so its last changes are not lost.
func TestFollowTimingStuckSubagent(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	o.instrument(t)
	o.exportsAs(t, testID, exportOf(testID, "", false, taskPart("prt_t1", testChild, "running")))
	o.exportsAs(t, testChild, exportOf(testChild, testID, false, `{"id":"prt_b","type":"tool","callID":"c","tool":"bash","state":{"status":"running","input":{"command":"sleep 1000"}}}`))
	m := startManual(t, o, nil)
	m.firstLook(t)
	m.drain(t)
	m.clk.Advance(active)
	m.clk.Tick(t) // active through its call: no export asked
	m.drain(t)
	n := o.exportsOf(testChild)
	step := func(by time.Duration, want int, what string) {
		t.Helper()
		m.clk.Advance(by)
		m.change(t)
		if got := o.exportsOf(testChild) - n; got != want {
			t.Fatalf("%s: exported %d times in all, want %d", what, got, want)
		}
	}
	step(0, 1, "a change while launching")
	step(stuckAfter, 2, "its final export, 5 minutes on")
	step(stuckEvery/2, 2, "a change within the minute")
	step(stuckEvery/2, 3, "a change a minute on")
	step(stuckEvery/2, 3, "a change within the minute again")
	// The end exports it once more, within the minute: the changes it
	// made since its last export are not lost.
	before := o.exportsOf(testChild)
	m.endFollow(t)
	if got := o.exportsOf(testChild); got != before+1 {
		t.Errorf("the end exported a stuck subagent %d times, want once", got-before)
	}
}

// With several sessions whose exports all see the database change under
// them (opencode's own touch), each is confirmed once: no export asks for
// another after the confirming ones.
func TestFollowTimingConfirmsSubagentsOnce(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	o.instrument(t)
	o.exportsAs(t, testID, exportOf(testID, "", true, taskPart("prt_t1", testChild, "completed")))
	o.exportsAs(t, testChild, exportOf(testChild, testID, false)) // working: active on changes
	m := startManual(t, o, nil)
	m.firstLook(t)
	m.drain(t)
	m.clk.Advance(active)
	m.clk.Tick(t)
	m.drain(t)
	o.write(t, "touch", "") // every export now touches the database, as opencode's does
	root, child := o.exportsOf(testID), o.exportsOf(testChild)
	m.change(t)
	if r, c := o.exportsOf(testID)-root, o.exportsOf(testChild)-child; r != 2 || c != 2 {
		t.Fatalf("a change exported the root %d and the subagent %d times, want each twice (once confirming)", r, c)
	}
	m.endFollow(t)
}

// writeDuring makes the export of session during replace root's export
// with next and touch the database, once: root's write landing while
// another session is exported. Call it after instrument.
func (o *fakeOpenCode) writeDuring(t *testing.T, during, root, next string) {
	t.Helper()
	o.write(t, "next-"+root+".json", next)
	script, err := os.ReadFile(o.cfg.Bin)
	if err != nil {
		t.Fatal(err)
	}
	wal := o.cfg.database() + "-wal"
	cat := "\tcat \"$D/export-$1.json\"\n"
	script = bytes.Replace(script, []byte(cat), []byte(cat+
		"\tif [ \"$1\" = '"+during+"' ] && [ -f \"$D/next-"+root+".json\" ]; then mv \"$D/next-"+root+".json\" \"$D/export-"+root+".json\"; printf x >> '"+wal+"'; fi\n"), 1)
	if err := os.WriteFile(o.cfg.Bin, script, 0o700); err != nil {
		t.Fatal(err)
	}
	settleExecutable(t, o.cfg.Bin)
}

// A root's write that lands while a subagent is being exported (the root
// past its window) is exported on the next look, not left for the next
// database change: the subagent's export saw the database change under it,
// so the next look is one of changes for every session.
func TestFollowTimingAnotherSessionsWrite(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	o.instrument(t)
	o.exportsAs(t, testID, exportOf(testID, "", true, taskPart("prt_t1", testChild, "completed")))
	o.exportsAs(t, testChild, exportOf(testChild, testID, false)) // working: exported on changes
	m := startManual(t, o, nil)
	m.firstLook(t)
	m.drain(t)
	m.clk.Advance(active)
	m.clk.Tick(t)
	m.drain(t)
	o.writeDuring(t, testChild, testID, exportOf(testID, "", true, taskPart("prt_t1", testChild, "completed"), textPart("late root")))
	m.change(t)
	if !strings.Contains(string(readLog(t, o.cfg.Repo, testID)), "late root") {
		t.Fatal("the root's write during the subagent's export waits for the next change")
	}
	m.endFollow(t)
}

// A finished subagent reused long after (a new call naming it, through
// task_id), whose export shows nothing new yet when the call is first
// seen, is active again: its later work is streamed on the next change,
// and its last work at the end, whether the call runs or was done at
// launch (a background one).
func TestFollowTimingReusedSubagent(t *testing.T) {
	t.Parallel()
	for _, status := range []string{statusRunning, statusCompleted} {
		t.Run(status, func(t *testing.T) {
			t.Parallel()
			o := newFakeOpenCode(t, "1.18.33")
			o.instrument(t)
			o.exportsAs(t, testID, exportOf(testID, "", true, taskPart("prt_t1", testChild, "completed")))
			o.exportsAs(t, testChild, exportOf(testChild, testID, true, textPart("done")))
			m := startManual(t, o, nil)
			m.firstLook(t)
			m.drain(t)
			m.clk.Advance(active)
			m.clk.Tick(t) // its final export
			m.drain(t)
			m.clk.Advance(stuckAfter + time.Minute)
			o.exportsAs(t, testID, exportOf(testID, "", false, taskPart("prt_t1", testChild, "completed"), taskPart("prt_t2", testChild, status)))
			m.change(t) // the reuse seen, the subagent not written yet
			o.exportsAs(t, testChild, exportOf(testChild, testID, false, textPart("second reply"),
				`{"id":"prt_b","type":"tool","callID":"c","tool":"bash","state":{"status":"running","input":{"command":"ls"}}}`))
			m.change(t)
			log := filepath.Join(childDir(o.cfg.Repo), testChild+".redacted.jsonl")
			if b, err := os.ReadFile(log); err != nil || !strings.Contains(string(b), "second reply") {
				t.Fatalf("the reused subagent's work is not in its log (%v)", err)
			}
			o.exportsAs(t, testID, exportOf(testID, "", true, taskPart("prt_t1", testChild, "completed"), taskPart("prt_t2", testChild, "completed")))
			o.exportsAs(t, testChild, exportOf(testChild, testID, true, textPart("last words")))
			m.endFollow(t)
			if b, err := os.ReadFile(log); err != nil || !strings.Contains(string(b), "last words") {
				t.Fatalf("the reused subagent's last work is not in its log at the end (%v)", err)
			}
		})
	}
}

// A background subagent whose call is done before it wrote a message (its
// first export has none) is not taken for a finished one: its first reply,
// written later, is streamed on the next change.
func TestFollowTimingEmptyBackgroundSubagent(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	o.instrument(t)
	o.exportsAs(t, testID, exportOf(testID, "", true, taskPart("prt_t1", testChild, "completed")))
	o.exportsAs(t, testChild, `{"info":{"id":"`+testChild+`","directory":"/repo","title":"t","parentID":"`+testID+`"},"messages":[]}`)
	m := startManual(t, o, nil)
	m.firstLook(t)
	m.drain(t)
	m.clk.Advance(active)
	m.clk.Tick(t)
	m.drain(t)
	o.exportsAs(t, testChild, exportOf(testChild, testID, true, textPart("first reply")))
	m.change(t)
	log := filepath.Join(childDir(o.cfg.Repo), testChild+".redacted.jsonl")
	if b, err := os.ReadFile(log); err != nil || !strings.Contains(string(b), "first reply") {
		t.Fatalf("the subagent's first reply is not in its log (%v)", err)
	}
	m.endFollow(t)
}

// A finished subagent changed later with no new call naming it (the user
// switched into it and prompted it, or reverted in it) gets its change
// streamed by the end's look, which exports every subagent once more.
func TestFollowTimingEndExportsAFinishedSubagent(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	o.instrument(t)
	o.exportsAs(t, testID, exportOf(testID, "", true, taskPart("prt_t1", testChild, "completed")))
	o.exportsAs(t, testChild, exportOf(testChild, testID, true, textPart("done")))
	m := startManual(t, o, nil)
	m.firstLook(t)
	m.drain(t)
	m.clk.Advance(active)
	m.clk.Tick(t) // its final export
	m.drain(t)
	o.exportsAs(t, testChild, exportOf(testChild, testID, true, textPart("prompted again")))
	n := o.exportsOf(testChild)
	m.change(t)
	if got := o.exportsOf(testChild); got != n {
		t.Fatalf("a finished subagent was exported %d times on a change, want none", got-n)
	}
	m.endFollow(t)
	if got := o.exportsOf(testChild); got != n+1 {
		t.Errorf("the end exported a finished subagent %d times, want once", got-n)
	}
	log := filepath.Join(childDir(o.cfg.Repo), testChild+".redacted.jsonl")
	if b, err := os.ReadFile(log); err != nil || !strings.Contains(string(b), "prompted again") {
		t.Fatalf("the finished subagent's later change is not in its log at the end (%v)", err)
	}
	if r := o.reports.String(); strings.Contains(r, "finished subagents") {
		t.Errorf("the end says finished subagents were left:\n%s", r)
	}
}

// The end's exports of finished subagents stop once FinalFlush has passed
// since the end's look began: those left are said, not exported.
func TestFollowTimingEndBoundsFinishedSubagents(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	o.instrument(t)
	o.exportsAs(t, testID, exportOf(testID, "", true, taskPart("prt_t1", testChild, "completed")))
	o.exportsAs(t, testChild, exportOf(testChild, testID, true, textPart("done")))
	m := startManual(t, o, nil)
	m.firstLook(t)
	m.drain(t)
	m.clk.Advance(active)
	m.clk.Tick(t) // its final export
	m.drain(t)
	n := o.exportsOf(testChild)
	o.write(t, "hold", "") // the end's export of the root holds
	close(m.end)
	select {
	case <-m.w.settle:
	case <-time.After(15 * time.Second):
		t.Fatal("Follow did not wait for the database to settle")
	}
	close(m.w.settled)
	waitFor(t, "the end's export of the root", m.o.held)
	m.clk.Advance(o.cfg.FinalFlush) // spent on the root's export
	o.remove(t, "hold")
	finished(t, m.done)
	if got := o.exportsOf(testChild); got != n {
		t.Errorf("past FinalFlush the end exported a finished subagent %d times, want none", got-n)
	}
	if r := o.reports.String(); !strings.Contains(r, NotStreaming+" "+testID+"'s 1 finished subagents") {
		t.Errorf("the finished subagent left is not said:\n%s", r)
	}
}
