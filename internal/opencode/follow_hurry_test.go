package opencode

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// awaitSettle waits for Follow to ask the database's watch to settle (end
// was closed).
func (m *manualFollow) awaitSettle(t *testing.T) {
	t.Helper()
	select {
	case <-m.w.settle:
	case <-time.After(15 * time.Second):
		t.Fatal("Follow did not ask the database to settle")
	}
}

// marked says the session's log is marked as its last export failed.
func marked(o *fakeOpenCode) bool {
	_, err := os.Lstat(filepath.Join(o.cfg.Repo, ".entire", "tmp", "opencode", failedName(testID)))
	return err == nil
}

// A hurry (a Ctrl-C just after opencode quit: the entire CLI kills this
// process 5 s later) once end is closed: the database's settle is not
// waited for; the session is exported a last time at once, ended, and
// flushed within what is left of hurryClose.
func TestFollowTimingHurryClosesWithoutTheSettle(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	o.instrument(t)
	o.exports(t, "v1_1.json")
	hurry := make(chan struct{})
	o.cfg.Hurry, o.cfg.FinalFlush = hurry, time.Minute // the hurry bounds the flush
	m := startManual(t, o, nil)
	m.firstLook(t)
	o.waitRuns(t, 1)
	close(m.end)
	m.awaitSettle(t)
	o.exports(t, "v1_3.json") // written as opencode exited
	close(hurry)
	finished(t, m.done) // the database never settled
	if got := o.runs(); got != 2 {
		t.Fatalf("opencode exported %d times, want 2 (the last export at the hurry)", got)
	}
	m.folds(t, "v1_3.json")
	if got := m.session().log(); got != endedFlushedStopped {
		t.Errorf("session calls %q, want ended, flushed, stopped", got)
	}
	if got := m.session().flushTime(); got > hurryClose || got < hurryClose-time.Second {
		t.Errorf("the final flush was given %v, want about %v (nothing of the hurry's time used yet)", got, hurryClose)
	}
	if marked(o) || strings.Contains(o.reports.String(), "Cannot export") {
		t.Errorf("the last export was taken for a failure:\n%s", o.reports.String())
	}
}

// A hurry while the last export runs too long: the export is cut
// hurryRuns after the hurry (opencode and what it started killed), the
// session is still ended and flushed, within what is left of hurryClose,
// and its last changes are said to be missing: the log is marked (list
// shows "last export failed") and the status log says why.
func TestFollowTimingHurryCutsALongExport(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "2.2.6")
	o.instrument(t)
	o.exports(t, "v1_1.json")
	hurry := make(chan struct{})
	o.cfg.Hurry, o.cfg.FinalFlush = hurry, time.Minute // the hurry bounds the flush
	m := startManual(t, o, nil)
	m.firstLook(t)
	o.waitRuns(t, 1)
	close(m.end)
	m.awaitSettle(t)
	o.write(t, "hold", "")
	close(hurry)
	waitFor(t, "the last export to hold", func() bool { return o.held() })
	for d := m.clk.Armed(t); d != hurryRuns; d = m.clk.Armed(t) { //nolint:revive // takes the timers asked before the cut's
	}
	m.clk.Advance(hurryRuns - time.Millisecond)
	select {
	case err := <-m.done:
		t.Fatalf("Follow returned (%v) before the cut", err)
	case <-time.After(100 * time.Millisecond):
	}
	m.clk.Advance(time.Millisecond)
	finished(t, m.done)
	if got := m.session().log(); got != endedFlushedStopped {
		t.Errorf("session calls %q, want ended, flushed, stopped", got)
	}
	if got, want := m.session().flushTime(), hurryClose-hurryRuns; got > want || got < want-time.Second {
		t.Errorf("the final flush was given %v, want about %v (what is left of %v)", got, want, hurryClose)
	}
	if !marked(o) {
		t.Error("the cut export left no mark")
	}
	r := o.reports.String()
	if !strings.Contains(r, "Cannot export OpenCode session "+testID) || !strings.Contains(r, errCut.Error()) ||
		!strings.Contains(r, NotStreaming+" "+testID+"'s last changes") {
		t.Errorf("the cut is not reported:\n%s", r)
	}
}

// A hurry while an export from before the end hangs (Follow waits in it):
// the hurry's time is when it came, not when Follow got to it, so the
// export is cut hurryRuns after it, and the flush has only what is left of
// hurryClose.
func TestFollowTimingHurryDuringAHeldExport(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	o.instrument(t)
	o.write(t, "hold", "")
	o.exports(t, "v1_1.json")
	hurry := make(chan struct{})
	o.cfg.Hurry, o.cfg.FinalFlush = hurry, time.Minute // the hurry bounds the flush
	m := startManual(t, o, nil)
	waitFor(t, "the export to hold", func() bool { return o.held() })
	close(m.end)
	close(hurry)
	for d := m.clk.Armed(t); d != hurryRuns; d = m.clk.Armed(t) { //nolint:revive // takes the timers asked before the cut's
	}
	m.clk.Advance(hurryRuns)
	finished(t, m.done)
	if got := m.session().log(); got != endedFlushedStopped {
		t.Errorf("session calls %q, want ended, flushed, stopped", got)
	}
	if got, want := m.session().flushTime(), hurryClose-hurryRuns; got > want || got < want-time.Second {
		t.Errorf("the final flush was given %v, want about %v (what is left of %v)", got, want, hurryClose)
	}
	if !marked(o) {
		t.Error("the cut export left no mark")
	}
}

// A hurry while the last export after the settle runs (the loop no longer
// looks; a Ctrl-C pressed again a second or two after opencode quit lands
// there): the export is cut hurryRuns after it, and the flush still has
// only what is left of hurryClose.
func TestFollowTimingHurryDuringTheSettledExport(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	o.instrument(t)
	o.exports(t, "v1_1.json")
	hurry := make(chan struct{})
	o.cfg.Hurry, o.cfg.FinalFlush = hurry, time.Minute // the hurry bounds the flush
	m := startManual(t, o, nil)
	m.firstLook(t)
	o.waitRuns(t, 1)
	close(m.end)
	m.awaitSettle(t)
	o.write(t, "hold", "")
	close(m.w.settled)
	waitFor(t, "the last export to hold", o.held)
	close(hurry)
	for d := m.clk.Armed(t); d != hurryRuns; d = m.clk.Armed(t) { //nolint:revive // takes the timers asked before the cut's
	}
	m.clk.Advance(hurryRuns)
	finished(t, m.done)
	if got := m.session().log(); got != endedFlushedStopped {
		t.Errorf("session calls %q, want ended, flushed, stopped", got)
	}
	if got, want := m.session().flushTime(), hurryClose-hurryRuns; got > want || got < want-time.Second {
		t.Errorf("the final flush was given %v, want about %v (what is left of %v)", got, want, hurryClose)
	}
	if !marked(o) {
		t.Error("the cut export left no mark")
	}
}
