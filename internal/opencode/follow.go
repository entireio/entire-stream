package opencode

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/sessionsource"
	"github.com/entireio/entire-stream/internal/trigger"
)

// Starter starts a transcript stream; *sessionsource.Starter satisfies it.
type Starter interface {
	Start(ctx context.Context, t sessionsource.Transcript) (sessionsource.Session, error)
}

var _ Starter = (*sessionsource.Starter)(nil)

const (
	defaultFinalFlush = 5 * time.Second
	// minGap is the least time between two runs of opencode: a change
	// sooner waits for it.
	minGap = time.Second
	// poll is how often the database's files are compared with how they
	// were after the last run (a stat, no opencode run), should a change
	// not be notified.
	poll = 2 * time.Second
	// active is how long after an export that changed something the session
	// is exported every poll, changed database or not: a write OpenCode made
	// while opencode ran is taken for the run's own, and must not wait for
	// the session's next change.
	active = 10 * time.Second
	// stuckAfter is how long a subagent's unfinished work or running
	// launch keeps it exported on every change with nothing changing in
	// it: a crashed or aborted session can show either for good.
	stuckAfter = 5 * time.Minute
	// stuckEvery is how often a stuck subagent is exported while the
	// database changes.
	stuckEvery = time.Minute
	// maxReported bounds the status lines remembered as said.
	maxReported = 256
)

// dbFiles are the names of the database files whose changes mean a
// session may have changed: the database and its write-ahead log. The
// shared-memory index (-shm) changes on reads too.
func dbFiles(db string) []string {
	name := filepath.Base(db)
	return []string{name, name + "-wal"}
}

// NotStreaming starts every Report line that means Follow refused the
// session or could not tell which new session is it, or that its last
// changes were not exported; the command keeps those lines for its summary.
const NotStreaming = "Not streaming OpenCode session"

// Follow streams session s until ctx ends (the stream is stopped and stays
// open) or end is closed (once the database settled, the session is
// exported a last time, ended and flushed within Config.FinalFlush).
//
// Each change of OpenCode's database (a notification, debounced, or a
// change of its files' sizes or times seen every 2 s) runs `opencode export`
// at most once a second, and appends to the session's log the messages that
// changed, redacted, and a drop line for those it no longer has; an export
// that changed something is followed by one more, so a change made while
// it ran isn't left waiting for the next. opencode itself touches the
// database, so a change it made (its files as they were when it exited) is
// not taken for one of the session's; a change of the session's made while
// opencode ran looks the same, so an export that changed nothing while the
// database changed under it is confirmed by one more, and for 10 s after an
// export that changed something the session is exported every 2 s whatever
// the database shows.
// An export that fails is reported and tried again on the next change;
// until one doesn't, the session's log is marked (List's ExportFailed).
//
// For a new session (Expect), each change first runs `opencode session
// list`: the one new session that ran in s.Dir is it; two at once are both
// refused, and new ones elsewhere are reported once and never streamed. A
// nil end never closes. It returns an error only when the file watch
// fails.
func Follow(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}) error {
	return followWith(ctx, cfg, s, sessions, end, realClock{}, watchDatabase, nil)
}

// clock is the time Follow keeps: realClock, or a test's, run by hand.
type clock interface {
	Now() time.Time
	After(d time.Duration) <-chan time.Time
	// Ticker ticks every d until stop is called.
	Ticker(d time.Duration) (ticks <-chan time.Time, stop func())
}

type realClock struct{}

func (realClock) Now() time.Time                         { return time.Now() }
func (realClock) After(d time.Duration) <-chan time.Time { return time.After(d) }
func (realClock) Ticker(d time.Duration) (<-chan time.Time, func()) {
	t := time.NewTicker(d)
	return t.C, t.Stop
}

// watcher is what Follow needs of trigger.FileWatch.
type watcher interface {
	Events() <-chan trigger.Event
	Errors() <-chan error
	Settle()
	Settled() <-chan struct{}
	Close() error
}

// watchDatabase watches database file db and its write-ahead log, in their
// folder.
func watchDatabase(db string) (watcher, error) {
	watch, err := trigger.NewFileWatch(trigger.Options{})
	if err != nil {
		return nil, fmt.Errorf("opencode: %w", err)
	}
	names := dbFiles(db)
	if err := watch.Watch(&trigger.Folder{Home: filepath.Dir(db)}, func(n string) bool { return slices.Contains(names, n) }); err != nil {
		_ = watch.Close()
		return nil, fmt.Errorf("opencode: watch OpenCode's database: %w", err)
	}
	return watch, nil
}

// followWith is Follow, keeping time with clk and watching the database
// with watch. busy, when not nil, is told when a look that runs opencode
// starts and once it is done (its time and fingerprint taken): a test steps
// clk only between looks.
func followWith(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}, clk clock, watch func(db string) (watcher, error), busy func(bool)) error {
	if !s.found {
		return errors.New("opencode: Follow needs a session from Expect, Locate or Latest")
	}
	if cfg.Report == nil {
		cfg.Report = func(string) {}
	}
	if cfg.FinalFlush <= 0 {
		cfg.FinalFlush = defaultFinalFlush
	}
	db := cfg.database()
	w, err := watch(db)
	if err != nil {
		return err
	}
	defer func() { _ = w.Close() }()
	f := &follower{ctx: ctx, cfg: cfg, clock: clk, starter: sessions, s: s, reported: map[string]bool{}, db: db, busy: busy}
	defer f.stop()
	f.look(true)
	if f.root == nil && !f.refused {
		if s.ID == "" {
			f.cfg.Report("Waiting for the new OpenCode session in " + s.Dir)
		} else {
			f.cfg.Report("Waiting for OpenCode session " + s.ID)
		}
	}
	ticks, stopTicks := clk.Ticker(poll)
	defer stopTicks()
	var due <-chan time.Time
	arm := func() {
		if due == nil && !f.ending {
			due = clk.After(max(0, f.last.Add(minGap).Sub(clk.Now())))
		}
	}
	for {
		if f.wantsAgain() {
			arm()
		}
		select {
		case <-ctx.Done():
			return nil
		case <-end:
			end, f.ending, due = nil, true, nil
			w.Settle()
		case ev := <-w.Events():
			if ev.Folder == nil {
				f.cfg.Report("File notifications overflowed; checking OpenCode's database again.")
			}
			if !f.ending {
				arm()
			}
		case <-ticks:
			if !f.ending {
				f.each(func(t *tracked) {
					if clk.Now().Before(t.activeUntil) {
						t.again = true
					}
				})
				arm()
			}
		case <-due:
			due = nil
			if !f.ending {
				f.look(false)
			}
		case <-w.Settled():
			f.look(true)
			f.finish()
			return nil
		case err := <-w.Errors():
			return fmt.Errorf("opencode: %w", err)
		}
	}
}

type follower struct {
	ctx       context.Context
	cfg       Config
	clock     clock
	starter   Starter
	s         Session // ID is set once a new session is found
	reported  map[string]bool
	refused   bool       // the session was refused (see the reports)
	ambiguous bool       // two new sessions appeared at once: none is streamed
	ending    bool       // end was closed
	busy      func(bool) // followWith's; nil but in tests

	db    string    // OpenCode's database file (Config.Database)
	print string    // the database files as the last opencode run left them
	last  time.Time // when the last opencode run ended

	root *tracked // the session, once its stream started
}

// tracked is a session the follower exports and streams: the root
// session, or a subagent of it.
type tracked struct {
	at     place  // its log
	stream string // its stream's session ID
	parent string // its ParentSessionID; "" for the root

	sess sessionsource.Session
	log  *sessionLog

	again bool // its last export changed something: export once more
	// confirming: its next export confirms one that changed nothing while
	// the database changed under it.
	confirming bool
	// activeUntil is when it stops being exported every poll (active after
	// an export that changed something).
	activeUntil time.Time
	failed      bool // its last export failed

	// A subagent's activity (see due):
	calling    bool      // a call of its launcher's naming it is pending or running
	unfinished bool      // its last export shows work not done
	changedAt  time.Time // its last export that changed something, or when it was found
	slowAt     time.Time // its last export while stuck
	final      bool      // exported since it was last active
}

func (t *tracked) id() string { return t.at.id }

// isActive is whether subagent t is exported on every change at now:
// within the window of its last change, or while a call launching it runs
// or its own export shows work not done, for at most stuckAfter with
// nothing changing in it.
func isActive(t *tracked, now time.Time) bool {
	return now.Before(t.activeUntil) || (t.calling || t.unfinished) && now.Sub(t.changedAt) < stuckAfter
}

// due is whether subagent t is exported by a look at now; changed: the
// database changed, or the look is forced (the end's).
func due(t *tracked, now time.Time, changed bool) bool {
	switch {
	case t.again:
		return true
	case isActive(t, now):
		return changed
	case t.failed:
		return changed // retried on the next change, not on a poll
	case !t.final:
		return true // its final export, since it was last active
	case t.calling || t.unfinished: // stuck
		return changed && now.Sub(t.slowAt) >= stuckEvery
	}
	return false
}

// wake is whether a poll at now asks for t's export: within the window of
// its last change (the root's rule, every session's), or, for a subagent,
// its final export once it is inactive. A failed one waits for a change.
func wake(t *tracked, now time.Time) bool {
	if now.Before(t.activeUntil) {
		return true
	}
	return t.parent != "" && !t.final && !t.failed && !isActive(t, now)
}

// exported notes subagent t's export at now: its final one when it is no
// longer active, the time of it when it is stuck. It must be called after
// the export's changes are taken (activeUntil, changedAt updated), or an
// export that changed something would count as the final one.
func exported(t *tracked, now time.Time) {
	if isActive(t, now) {
		t.final = false
		return
	}
	t.final = true
	if t.calling || t.unfinished {
		t.slowAt = now
	}
}

// each calls fn for every tracked session: the root, then its
// subagents in the order found.
func (f *follower) each(fn func(*tracked)) {
	if f.root != nil {
		fn(f.root)
	}
}

// wantsAgain is whether a tracked session asks for another export.
func (f *follower) wantsAgain() bool {
	again := false
	f.each(func(t *tracked) { again = again || t.again })
	return again
}

// reportOnce reports msg the first time it is seen (bounded).
func (f *follower) reportOnce(msg string) {
	if f.reported[msg] {
		return
	}
	if len(f.reported) >= maxReported {
		clear(f.reported)
	}
	f.reported[msg] = true
	f.cfg.Report(msg)
}

func (f *follower) refuse(msg string) {
	f.refused = true
	f.reportOnce(NotStreaming + msg)
}

// fingerprint is the database files' sizes and times (a stat each, never
// read): a change of OpenCode's shows in it.
func (f *follower) fingerprint() string {
	var b strings.Builder
	for _, name := range dbFiles(f.db) {
		info, err := os.Lstat(filepath.Join(filepath.Dir(f.db), name))
		if err != nil {
			b.WriteString("-;")
			continue
		}
		fmt.Fprintf(&b, "%d@%d;", info.Size(), info.ModTime().UnixNano())
	}
	return b.String()
}

// look exports when the database changed since the last opencode run, or
// a session asks for another export (force: always): it finds a new
// session first and starts its stream, then exports it.
func (f *follower) look(force bool) {
	changed := f.fingerprint() != f.print
	if f.ambiguous || !force && !changed && !f.wantsAgain() {
		return
	}
	if f.busy != nil {
		f.busy(true)
		defer f.busy(false) // after the time and fingerprint below
	}
	defer func() { f.print, f.last = f.fingerprint(), f.clock.Now() }()
	if f.s.ID == "" && !f.discover() {
		return
	}
	if f.root == nil && !f.start() {
		return
	}
	if force || changed || f.root.again {
		f.exportTracked(f.root)
	}
}

// exportTracked exports t and takes the export (take).
func (f *follower) exportTracked(t *tracked) {
	confirming := t.confirming
	t.again, t.confirming = false, false
	before := f.fingerprint()
	data, err := export(f.ctx, f.cfg, t.id())
	f.take(t, data, err, confirming, before)
}

// take appends what changed in export data (err: it failed) to t's log and
// wakes its stream; before is the database's fingerprint before the export
// ran.
func (f *follower) take(t *tracked, data []byte, err error, confirming bool, before string) {
	if err == nil {
		// As the old update: an export it can't read, or a log it can't
		// write, changes nothing (0, 0), and a database changed under it
		// still asks for the confirming export.
		var changed, drops int
		lines, perr := transcript.OpenCodeSnapshotLines(data)
		if perr != nil {
			err = fmt.Errorf("read the export: %w", perr)
		} else {
			changed, drops, err = t.log.updateLines(lines)
		}
		switch {
		case changed+drops > 0:
			t.again, t.activeUntil = true, f.clock.Now().Add(active)
			t.sess.Changed()
		case !confirming && f.fingerprint() != before:
			// The database changed while opencode ran: its own touch, or
			// a write the export may have missed. Export once more; that
			// export's own touch asks for no other.
			t.again, t.confirming = true, true
		}
	}
	if f.ctx.Err() != nil && err != nil {
		return // stopped: not a failure of the export
	}
	t.failed = err != nil
	if err != nil {
		what := "session " // as the old report, for the root
		if t.parent != "" {
			what = "subagent "
		}
		f.reportOnce("Cannot export OpenCode " + what + t.id() + " (tried again on its next change): " + err.Error())
	}
	if markErr := t.log.markFailed(t.failed); markErr != nil {
		f.reportOnce("OpenCode session " + t.id() + ": " + markErr.Error())
	}
}

// discover looks for a new session among OpenCode's sessions: the one not
// known before that ran in s.Dir. Others new elsewhere are reported once;
// two in s.Dir are refused for good.
func (f *follower) discover() bool {
	all, err := sessions(f.ctx, f.cfg)
	if err != nil {
		if f.ctx.Err() == nil {
			f.reportOnce("Cannot list OpenCode's sessions (tried again on the next change): " + err.Error())
		}
		return false
	}
	here := sameDir(f.s.Dir)
	var found []string
	for _, s := range all {
		switch {
		case f.s.known[s.ID]:
		case here(s.Directory):
			found = append(found, s.ID)
		default:
			f.s.known[s.ID] = true
			f.reportOnce("Skipping new OpenCode session " + s.ID + ": it runs in " + s.Directory + ", not " + f.s.Dir + ".")
		}
	}
	switch len(found) {
	case 0:
		return false
	case 1:
		f.s.ID = found[0]
		return true
	}
	slices.Sort(found)
	f.ambiguous = true
	f.refuse(": " + strings.Join(found, " and ") + " appeared together in " + f.s.Dir +
		"; another opencode runs in this folder, so neither is streamed. To stream one, quit it and run 'entire stream opencode -- --session <id>'.")
	return false
}

// start tracks the session found as the root: it opens it (open) and says
// so. A failure is reported and tried again on the next change.
func (f *follower) start() bool {
	t := &tracked{at: place{id: f.s.ID}, stream: f.s.ID}
	if err := f.open(t); err != nil {
		f.refuse(" " + t.id() + err.Error())
		return false
	}
	f.root = t
	f.cfg.Report("Streaming OpenCode session " + t.id())
	f.cfg.Report("Its messages, redacted, are logged to " + logPath(f.cfg, t.id()))
	return true
}

// open starts the stream of t's log, creating the log first (the stream's
// lock, taken when it opens, keeps a second writer away), then opens the
// log to append to it. Its error is the rest of the refusal's sentence,
// after the session's ID.
func (f *follower) open(t *tracked) error {
	repo := f.cfg.Repo
	if err := createLog(repo, t.at); err != nil {
		return fmt.Errorf(" (tried again on the next change): %w", err)
	}
	at := t.at
	tr := sessionsource.Transcript{
		SessionID:       t.stream,
		Agent:           AgentName,
		CWD:             repo,
		NewAdapter:      func() sessionsource.Adapter { return newAdapter() },
		Open:            func() (*os.File, error) { return openLogRead(repo, at) },
		Edits:           editNaming(repo, f.s.Dir),
		ParentSessionID: t.parent,
	}
	started, err := f.starter.Start(f.ctx, tr)
	if err != nil {
		return fmt.Errorf(": cannot start its stream (tried again on the next change): %w", err)
	}
	log, err := openLog(repo, t.at)
	if err != nil {
		started.Stop()
		return fmt.Errorf(" (tried again on the next change): %w", err)
	}
	t.sess, t.log = started, log
	return nil
}

// finish ends and flushes the session, or says why there is none.
func (f *follower) finish() {
	switch {
	case f.root == nil && f.refused:
		f.cfg.Report("The OpenCode session was refused (see above); nothing was streamed.")
		return
	case f.root == nil && f.s.ID == "":
		f.cfg.Report("No new OpenCode session appeared in " + f.s.Dir + "; nothing was streamed.")
		return
	case f.root == nil:
		f.cfg.Report("OpenCode session " + f.s.ID + " could not be exported (see above); nothing was streamed.")
		return
	}
	name := "OpenCode session " + f.root.id()
	if f.root.failed {
		f.cfg.Report(NotStreaming + " " + f.root.id() + "'s last changes: its last export failed (see above).")
	}
	sessionsource.End(f.ctx, f.cfg.FinalFlush, f.cfg.Report, name, f.named(name))
	f.cfg.Report(name + " ended")
}

// named is every started session with its name for End's reports: the
// root as name, then its subagents.
func (f *follower) named(name string) []sessionsource.Named {
	return []sessionsource.Named{{Name: name, Session: f.root.sess}}
}

// stop stops every tracked session's stream if it started (ended or not),
// and closes its log.
func (f *follower) stop() {
	f.each(func(t *tracked) {
		if t.sess != nil {
			t.sess.Stop()
			t.sess = nil
		}
		if t.log != nil {
			t.log.close()
			t.log = nil
		}
	})
}
